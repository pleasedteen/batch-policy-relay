import { config, log } from '../common/config.ts';
import { httpCall, HttpCallError } from '../common/http.ts';
import type { ForwarderStore, PacketWithRecords } from './store.ts';

interface AckResp {
  duplicate: boolean;
  newlyAccepted: number;
  watermark: number;
  packetAccepted: boolean;
}

/** 后台组包 + 投递循环。所有状态都在 SQLite 里，本循环无内存态，重启即恢复。 */
export class SenderLoop {
  private timer: NodeJS.Timeout | null = null;
  private running = false;
  /** 故障夹具：开启后所有投递强制失败，确定性制造在途包（模拟 ACK 黑洞） */
  blackhole = false;

  constructor(private store: ForwarderStore) {}

  start(): void {
    if (this.timer) return;
    this.timer = setInterval(() => void this.tick(), config.forwarderTickMs);
    // 常驻服务：定时器必须保活事件循环，不能 unref
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
  }

  /** 组包阶段：检查规模 = 通道数 × 窗口上限，与已收历史、未组包积压条数无关 */
  private buildPhase(): void {
    for (const ch of this.store.listChannels()) {
      const slots = config.maxInflightPerChannel - this.store.inflightCount(ch.channel);
      if (slots <= 0) continue;
      for (let i = 0; i < slots; i++) {
        // 不足一包的尾部不自动组包，等记录凑满或值班人员手动 flush
        if (!this.store.buildPacket(ch.channel, false)) break;
      }
    }
  }

  /** 发送阶段：到期的在途包投给接收端；成功即 ACK 推进水位，失败按退避重试 */
  private async sendPhase(now: number): Promise<void> {
    // 每个 tick 最多发送的包数与在途窗口同阶
    const budget = Math.max(4, this.store.listChannels().length * config.maxInflightPerChannel);
    for (let i = 0; i < budget; i++) {
      const pkt = this.store.nextDuePacket(now);
      if (!pkt) break;
      await this.deliver(pkt);
    }
  }

  private async deliver(pkt: PacketWithRecords): Promise<void> {
    if (this.blackhole) {
      this.store.markAttempt(pkt.id, Date.now() + 500, 'fault-injection: blackhole (ACK 丢失夹具)');
      return;
    }
    // 每包按通道当前路由解析接收端：迁移切路由后新包/重试包立即走新实例，其他通道仍走原端
    const route = this.store.routeFor(pkt.channel);
    try {
      const resp = await this.sendPacket(pkt, route.port);
      if (!resp.packetAccepted) {
        // 接收端只把包缓冲了下来（前序缺口未补齐）：保持在途，稍后重试，绝不当作已确认
        this.store.markAttempt(pkt.id, Date.now() + config.forwarderTickMs * 2, 'buffered at receiver (gap)');
        log('forwarder', `buffered   ${pkt.packetKey}（接收端有前序缺口，保持在途稍后重试）`);
        return;
      }
      const r = this.store.confirmPacket(pkt.id);
      log(
        'forwarder',
        `deliver ok  ${pkt.packetKey} (${pkt.seqs.length} recs, dup=${resp.duplicate}) -> ${route.receiverId}:${route.port} ` +
          `-> wm=${r.advancedTo}, confirmed=${r.confirmed}, removed=${r.removed}`,
      );
    } catch (e) {
      if (e instanceof HttpCallError && e.code === 'CHANNEL_MIGRATED') {
        await this.handleChannelMigrated(pkt, route.port);
        return;
      }
      const err = (e as Error).message;
      // 轻量指数退避：100ms 起、上限 1s；接收端重启或黑洞关闭后由 rearmInflight 立即重置，秒级收敛
      const attempts = this.attemptsOf(pkt.id);
      const backoff = Math.min(1000, 100 * 2 ** Math.min(3, attempts));
      this.store.markAttempt(pkt.id, Date.now() + backoff, err);
      log('forwarder', `deliver fail ${pkt.packetKey} attempt=${attempts + 1} next+${backoff}ms :: ${err}`);
    }
  }

  /** 向指定接收实例投递整包（协议与旧版完全一致，接收端幂等裁决） */
  private sendPacket(pkt: PacketWithRecords, port: number): Promise<AckResp> {
    return httpCall<AckResp>(
      'POST',
      port,
      '/packets',
      {
        packetKey: pkt.packetKey,
        channel: pkt.channel,
        specVersion: pkt.specVersion,
        firstSeq: pkt.firstSeq,
        lastSeq: pkt.lastSeq,
        seqs: pkt.seqs,
        records: pkt.records,
      },
      4000,
    );
  }

  /**
   * 源端迁移栅栏拒绝（409 CHANNEL_MIGRATED）：
   *  - 若路由表已切到新端（本次请求发出后恰好完成切流），立刻用当前路由把同一包改投新端；
   *  - 若路由仍指向被封闭的源端（fence 与 switch 之间的交接窗口），用短延迟等待编排器切路由，
   *    不按普通故障拉长退避。包始终留在 inflight，记录不丢。
   */
  private async handleChannelMigrated(pkt: PacketWithRecords, sentPort: number): Promise<void> {
    const current = this.store.routeFor(pkt.channel);
    if (current.port !== sentPort) {
      try {
        const resp = await this.sendPacket(pkt, current.port);
        if (!resp.packetAccepted) {
          this.store.markAttempt(pkt.id, Date.now() + config.forwarderTickMs * 2, 'buffered at migrated target (gap)');
          return;
        }
        const r = this.store.confirmPacket(pkt.id);
        log(
          'forwarder',
          `migrate redirect ${pkt.packetKey} ${pkt.channel}: 源端 ${sentPort} 已栅栏，改投 ${current.receiverId}:${current.port} ` +
            `ok -> wm=${r.advancedTo}`,
        );
        return;
      } catch (e2) {
        if (e2 instanceof HttpCallError && e2.code === 'CHANNEL_MIGRATED') {
          this.store.markAttempt(pkt.id, Date.now() + 120, 'migration fence on current route target');
          return;
        }
        const attempts = this.attemptsOf(pkt.id);
        const backoff = Math.min(1000, 100 * 2 ** Math.min(3, attempts));
        this.store.markAttempt(pkt.id, Date.now() + backoff, (e2 as Error).message);
        return;
      }
    }
    this.store.markAttempt(
      pkt.id,
      Date.now() + 120,
      `source ${sentPort} fenced (CHANNEL_MIGRATED, cut boundary enforced); awaiting route switch to ${current.receiverId}:${current.port}`,
    );
    log('forwarder', `migrate fence ${pkt.channel} ${pkt.packetKey} 被源端拒绝入账，等待路由切换（120ms 后重试）`);
  }

  private attemptsOf(id: number): number {
    const row = this.db2
      .prepare('SELECT attempts FROM packets WHERE id=?')
      .get(id) as { attempts: number } | undefined;
    return row?.attempts ?? 0;
  }

  private get db2() {
    return this.store.db;
  }

  async tick(): Promise<void> {
    if (this.running) return;
    this.running = true;
    try {
      this.buildPhase();
      await this.sendPhase(Date.now());
    } catch (e) {
      log('forwarder', `tick error: ${(e as Error).message}`);
    } finally {
      this.running = false;
    }
  }
}
