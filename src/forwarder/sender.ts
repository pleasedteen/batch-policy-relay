import { config, log } from '../common/config.ts';
import { httpCall } from '../common/http.ts';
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
  /** 通道级故障夹具：仅这些通道的投递强制失败（迁移验证用，不影响其他通道） */
  private channelBlackhole = new Set<string>();

  constructor(private store: ForwarderStore) {}

  setChannelBlackhole(channel: string, on: boolean): void {
    if (on) this.channelBlackhole.add(channel);
    else this.channelBlackhole.delete(channel);
  }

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
    const route = this.store.getRoute(pkt.channel);
    if (this.blackhole || this.channelBlackhole.has(pkt.channel)) {
      const scope = this.channelBlackhole.has(pkt.channel) && !this.blackhole
        ? `channel-blackhole: ${pkt.channel}`
        : 'blackhole (ACK 丢失夹具)';
      this.store.markAttempt(pkt.id, Date.now() + 500, `fault-injection: ${scope}`);
      return;
    }
    try {
      const resp = await httpCall<AckResp>(
        'POST',
        route.port,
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
        route.host,
      );
      if (!resp.packetAccepted) {
        // 接收端只把包缓冲了下来（前序缺口未补齐）：保持在途，稍后重试，绝不当作已确认
        this.store.markAttempt(pkt.id, Date.now() + config.forwarderTickMs * 2, 'buffered at receiver (gap)');
        log('forwarder', `buffered   ${pkt.packetKey}（接收端有前序缺口，保持在途稍后重试）`);
        return;
      }
      const r = this.store.confirmPacket(pkt.id);
      log(
        'forwarder',
        `deliver ok  ${pkt.packetKey} (${pkt.seqs.length} recs, dup=${resp.duplicate}) ` +
          `-> wm=${r.advancedTo}, confirmed=${r.confirmed}, removed=${r.removed}`,
      );
    } catch (e) {
      const err = (e as Error).message;
      // 轻量指数退避：100ms 起、上限 1s；接收端重启或黑洞关闭后由 rearmInflight 立即重置，秒级收敛
      const attempts = this.attemptsOf(pkt.id);
      const backoff = Math.min(1000, 100 * 2 ** Math.min(3, attempts));
      this.store.markAttempt(pkt.id, Date.now() + backoff, err);
      log('forwarder', `deliver fail ${pkt.packetKey} attempt=${attempts + 1} next+${backoff}ms :: ${err}`);
    }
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
