import { config, log } from '../common/config.ts';
import { httpCall } from '../common/http.ts';
import { faultState } from './fault.ts';
import type { BatchItemRow, PublisherStore } from './store.ts';

interface SpecResp {
  channel: string;
  specVersion: number;
  superseded: number;
  replayed: boolean;
}

/**
 * 批次调度器。全部状态在 SQLite，无内存态：
 *  - 组被暂停时，只拦住“还没启动的发布/回退批次”；已在 switching 的单项继续完成
 *  - 转发服务规格切换不受在途旧包 ACK 影响（转发端自行作废旧包并重组）
 */
export class Scheduler {
  private timer: NodeJS.Timeout | null = null;
  private running = false;
  private holdLogged = false;

  constructor(private store: PublisherStore) {}

  start(): void {
    if (this.timer) return;
    const recovered = this.store.recoverStaleSwitching();
    if (recovered > 0) log('publisher', `recovered ${recovered} stale switching items after restart`);
    // 对账与驱动都走同一个串行 tick，绝不在 tick 之外发起并发的转发端调用
    this.timer = setInterval(() => {
      this.tick().catch((e) => log('publisher', `tick crashed: ${(e as Error).message}`));
    }, config.publisherTickMs);
    // 常驻服务：定时器必须保活事件循环，不能 unref
  }

  private async reconcileChannels(): Promise<void> {
    const pending = this.store.listChannels().filter((c) => c.cur_version === 0);
    if (pending.length === 0) return;
    for (const ch of pending) {
      try {
        const resp = await httpCall<{ created: boolean; batchSize: number; specVersion: number }>(
          'POST', config.forwarderPort, '/channels/register',
          { channel: ch.channel, batchSize: ch.batch_size }, 3000,
        );
        this.store.markReconciled(ch.channel, resp.specVersion);
        log('publisher', `reconcile ${ch.channel} initial batchSize=${resp.batchSize} created=${resp.created}`);
      } catch (e) {
        log('publisher', `reconcile ${ch.channel} 暂时失败（转发服务未就绪，下轮再试）: ${(e as Error).message}`);
      }
    }
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
  }

  /** 故障夹具：目标批次已结束则冻结整个调度（每个节拍入口与批循环入口都检查） */
  private isHeld(): boolean {
    const hold = faultState.get().holdAfterBatchId;
    if (hold === null) return false;
    const held = this.store.getBatch(hold) as { state: string } | undefined;
    const active = !!held && ['pending', 'running', 'paused'].includes(held.state);
    if (!active && held && !this.holdLogged) {
      log('publisher', `scheduler held by fault fixture after batch #${hold}（reset 前后续批次不启动）`);
      this.holdLogged = true;
    }
    return !!held && !active;
  }

  async tick(): Promise<void> {
    // 必须在 running 重入守卫之前判断，保证每个节拍入口都被拦住，不会被长 tick 的重入绕过
    if (this.isHeld()) return;
    if (this.running) return;
    this.running = true;
    try {
      const batches = this.store.activeBatches() as
        { id: number; group_name: string; state: string; materialized: number }[];
      if (batches.length === 0) {
        // 空闲节拍继续对账，等转发服务恢复后补齐初始规格
        await this.reconcileChannels();
        return;
      }
      for (const b of batches) {
        // 夹具冻结点：前一批次在本 tick 内刚结束时，立刻停住，后续批次（如排队回退）不物化
        if (this.isHeld()) return;
        // 同组严格 FIFO：前序批次未结束，本批次（含重启后立即提交的回退）只排队，
        // 回退批次连单项都不物化，等前序发布实际切换完成后再按实际通道状态展开
        const earlier = this.store.hasEarlierActiveBatch(b.group_name, b.id);
        if (earlier) continue;

        // 队首回退批次：此刻才物化（前序发布已实际切换，回退点与通道规格都是最新事实）
        if (b.materialized === 0) {
          const r = this.store.materializeRollback(b.id);
          log('publisher', `rollback batch #${b.id} materialized at group head: ${r.items} items, skipped=${r.skipped.join(',') || '-'}`);
        }

        const paused = this.store.isPaused(b.group_name);
        const items = this.store.itemsOf(b.id);
        const pending = items.filter((i) => i.state === 'pending');
        const switching = items.filter((i) => i.state === 'switching');
        const failed = items.filter((i) => i.state === 'failed');

        if (items.length === 0 || (pending.length === 0 && switching.length === 0)) {
          this.store.setBatchState(b.id, failed.length > 0 ? 'failed' : 'done');
          log('publisher', `batch #${b.id} -> ${failed.length > 0 ? 'failed' : 'done'}`);
          continue;
        }

        if (paused && switching.length === 0) {
          // 暂停只拦住还没启动的批次
          if (b.state !== 'paused') {
            this.store.setBatchState(b.id, 'paused');
            log('publisher', `batch #${b.id} paused (group ${b.group_name})`);
          }
          continue;
        }
        // 暂停已解除（或本就未暂停）：若批次停在 paused，先拨回 running 再继续驱动
        if (b.state !== 'running') {
          this.store.setBatchState(b.id, 'running');
          log('publisher', `batch #${b.id} running (group ${b.group_name})`);
        }

        // 每个 tick 推进一个单项；switching 优先（崩溃恢复场景），其次最早的 pending
        const item = switching[0] ?? pending[0];
        await this.drive(b.id, item);
      }
    } catch (e) {
      log('publisher', `scheduler error: ${(e as Error).message}`);
    } finally {
      this.running = false;
    }
  }

  private async drive(batchId: number, item: BatchItemRow): Promise<void> {
    try {
      if (item.state === 'pending') this.store.markItem(item.id, 'switching', null);
      const resp = await httpCall<SpecResp>(
        'POST',
        config.forwarderPort,
        `/channels/${encodeURIComponent(item.channel)}/spec`,
        // 稳定幂等键：转发端对同一单项的崩溃重试只回放首次结果，规格版本只推进一次
        { batchSize: item.to_spec, opKey: item.op_key ?? `item:${item.id}` },
        5000,
      );
      // 故障夹具：转发端已生效、本地尚未记账的精确崩溃窗口（命中即硬退出）
      faultState.afterSpecAcked(item.channel);
      // 单事务幂等记账：转发端已生效而本端崩溃过的场景下，回退点只记录/消费一次，
      // 本地版本与转发端实际版本对齐一次
      const r = this.store.completeItem(item, resp.specVersion);
      this.store.markItemDone(item.id);
      log(
        'publisher',
        `batch #${batchId} item ${item.channel} -> batchSize=${item.to_spec} ` +
          `(forwarder v${resp.specVersion}${resp.replayed ? ' replay' : ''}, superseded ${resp.superseded}${r.alreadyCompleted ? ', bookkeeping replay' : ''})`,
      );
    } catch (e) {
      const err = (e as Error).message;
      this.store.markItem(item.id, 'failed', err);
      log('publisher', `batch #${batchId} item ${item.channel} failed: ${err}（下个节拍自动重试）`);
      // failed 单项由调度器在下一轮重新拾起（active 批次里仍有 pending 等价物时不会卡死）
      this.store.requeueFailed(item.id);
    }
  }
}
