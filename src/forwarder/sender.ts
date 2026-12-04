import { config, log } from '../common/config.ts';
import { httpCall } from '../common/http.ts';
import type { ShipmentAck } from '../common/types.ts';
import type { ForwarderStore, PacketWithRecords } from './store.ts';

/** 后台组包 + 合并投递循环。所有状态都在 SQLite 里，本循环无内存态，重启即恢复。 */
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

  /**
   * 发送阶段：到期的在途包按“每请求最多 shipmentMaxPackets 个逻辑包”合并投递，
   * 降低 HTTP 与接收库事务开销。空闲时单个就绪小包在本节拍即随批发出，
   * 不为凑批多等——最多等一个转发节拍。
   */
  private async sendPhase(now: number): Promise<void> {
    const perShipment = Math.max(1, config.shipmentMaxPackets);
    // 每个 tick 最多发送的包数与在途窗口同阶
    const budget = Math.max(perShipment, this.store.listChannels().length * config.maxInflightPerChannel);
    let sent = 0;
    while (sent < budget) {
      const batch = this.store.duePackets(now, Math.min(perShipment, budget - sent));
      if (batch.length === 0) break;
      // 批内按 通道+首seq 排序：同一通道的多个包在一次混送中也按通道序号交付
      batch.sort((a, b) => (a.channel === b.channel ? a.firstSeq - b.firstSeq : a.channel < b.channel ? -1 : 1));
      await this.deliverBatch(batch);
      sent += batch.length;
    }
  }

  /**
   * 合并投递一批逻辑包（可能跨通道）。运输层合并不改任何包边界：
   * 接收端逐包裁决、逐包回执，本方法只按回执清理“已被完整收下”的包。
   */
  private async deliverBatch(packets: PacketWithRecords[]): Promise<void> {
    if (packets.length === 0) return;
    if (this.blackhole) {
      for (const pkt of packets) {
        this.store.markAttempt(pkt.id, Date.now() + 500, 'fault-injection: blackhole (ACK 丢失夹具)');
      }
      return;
    }
    const shipment = packets.map((pkt) => ({
      packetKey: pkt.packetKey,
      channel: pkt.channel,
      specVersion: pkt.specVersion,
      firstSeq: pkt.firstSeq,
      lastSeq: pkt.lastSeq,
      seqs: pkt.seqs,
      records: pkt.records,
    }));
    let resp: ShipmentAck;
    try {
      resp = await httpCall<ShipmentAck>('POST', config.receiverPort, '/packets/batch', { packets: shipment }, 4000);
      this.store.bumpDeliveryRequests();
    } catch (e) {
      // 请求已发出但回执丢失/连接失败也算一次投递请求
      this.store.bumpDeliveryRequests();
      const err = (e as Error).message;
      // 整批回执丢失不等于整批未收：接收端可能已提交。保持在途，幂等重投即可。
      for (const pkt of packets) {
        const attempts = this.attemptsOf(pkt.id);
        const backoff = Math.min(1000, 100 * 2 ** Math.min(3, attempts));
        this.store.markAttempt(pkt.id, Date.now() + backoff, err);
      }
      log('forwarder', `shipment fail (${packets.length} packets) :: ${err}`);
      return;
    }
    const byKey = new Map(resp.results.map((r) => [r.packetKey, r]));
    let ok = 0, buffered = 0, rejected = 0, missing = 0;
    for (const pkt of packets) {
      const r = byKey.get(pkt.packetKey);
      if (!r) {
        // 回执里缺这个包：绝不按已确认处理，保持在途稍后重试
        missing += 1;
        this.store.markAttempt(pkt.id, Date.now() + config.forwarderTickMs * 2, 'receipt missing for packet');
        continue;
      }
      if (r.error) {
        // 坏包被接收端拒收：同批其他包不受影响；本包退避重试
        rejected += 1;
        const attempts = this.attemptsOf(pkt.id);
        const backoff = Math.min(1000, 100 * 2 ** Math.min(3, attempts));
        this.store.markAttempt(pkt.id, Date.now() + backoff, `receiver rejected: ${r.error}`);
        continue;
      }
      if (!r.packetAccepted) {
        // 接收端只把包缓冲了下来（前序缺口未补齐）：保持在途，稍后重试，绝不当作已确认
        buffered += 1;
        this.store.markAttempt(pkt.id, Date.now() + config.forwarderTickMs * 2, 'buffered at receiver (gap)');
        continue;
      }
      ok += 1;
      const c = this.store.confirmPacket(pkt.id);
      log(
        'forwarder',
        `deliver ok  ${pkt.packetKey} (${pkt.seqs.length} recs, dup=${r.duplicate}) ` +
          `-> wm=${c.advancedTo}, confirmed=${c.confirmed}, removed=${c.removed}`,
      );
    }
    log(
      'forwarder',
      `shipment ${packets.length} packets -> ok=${ok} buffered=${buffered} rejected=${rejected} missing=${missing}`,
    );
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
