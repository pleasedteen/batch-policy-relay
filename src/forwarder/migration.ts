import { httpCall, HttpCallError, HttpError } from '../common/http.ts';
import { log } from '../common/config.ts';
import type { ForwarderStore, MigrationRow } from './store.ts';

export interface StartMigrationInput {
  channel: string;
  to: { id: string; port: number; label?: string };
  migrationId?: string;
  epoch?: number;
}

interface SourceFenceReport {
  migrationId: string;
  epoch: number;
  channel: string;
  cutSeq: number;
  watermark: number;
  acceptedCount: number;
  acceptedRange: { first: number | null; last: number | null };
  buffered: { packetKey: string; firstSeq: number; lastSeq: number }[];
  reused: boolean;
}

interface TargetSeedReport {
  migrationId: string;
  epoch: number;
  channel: string;
  cutSeq: number;
  watermark: number;
  previousWatermark: number;
  reused: boolean;
}

const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

/**
 * 通道在线迁移编排器。自身无内存态：每一步的结果都落在 forwarder SQLite 的
 * migrations 行与接收端 channel_ownership 表里，因此转发端或任一接收端在交接
 * 途中重启后，重复调用对应步骤（或 advance）即可幂等续跑，实收边界不变。
 *
 * 步骤顺序：
 *   created --fence--> fenced  （源端事务拍下最后实收水位 cutSeq 并封闭通道）
 *           --seed-->  seeded  （目标端按 cutSeq 播种水位）
 *           --switch-->routed （转发端通道路由原子切到目标端 + rearm 在途包）
 *           --complete--> done
 * 路由在 switch 之前始终指向源端：目标端就绪前、甚至 fence 之后的短暂窗口里，
 * 原端仍是默认路由目标（fence 后的迟到请求会被源端 409 拒绝，发送循环自动改投/短退避）。
 */
export class MigrationManager {
  constructor(private store: ForwarderStore) {}

  /** 创建迁移单并登记目标端；不触碰路由与投递 */
  start(input: StartMigrationInput): { migration: MigrationRow; routeBefore: ReturnType<ForwarderStore['routeFor']> } {
    const channel = input.channel;
    const toPort = Number(input.to?.port);
    const toId = input.to?.id;
    if (!channel || !toId || !Number.isInteger(toPort) || toPort <= 0) {
      throw new HttpError(400, 'body 需要 { channel, to: { id, port } }，port 为正整数');
    }
    if (!this.store.getChannel(channel)) {
      throw new HttpError(404, `forwarder 尚无通道 ${channel}，请先 register`);
    }
    const routeBefore = this.store.routeFor(channel);
    const migration = this.store.createMigration({
      channel,
      toReceiverId: toId,
      toPort,
      label: input.to.label,
      migrationId: input.migrationId,
      epoch: input.epoch,
    });
    log(
      'forwarder',
      `迁移创建 ${migration.migration_id}: ${channel} 路由仍在 ` +
        `${migration.from_receiver_id}:${migration.from_port} -> 目标 ${migration.to_receiver_id}:${migration.to_port}（未切流）`,
    );
    return { migration, routeBefore };
  }

  /** 步骤 1：源端栅栏 + 拍边界（幂等；源端重启后同 migrationId 返回同一边界） */
  async fence(migrationId: string): Promise<MigrationRow> {
    let m = this.require(migrationId);
    if (m.phase === 'created') {
      const body = {
        migrationId: m.migration_id,
        epoch: m.epoch,
        channel: m.channel,
        targetId: m.to_receiver_id,
        targetPort: m.to_port,
      };
      const report = await this.callReceiver<SourceFenceReport>(
        'fence-source', m.from_port, '/migrate/fence', body,
      );
      m = this.store.markMigrationFenced(m.migration_id, report.cutSeq, report);
      log(
        'forwarder',
        `迁移 fence 完成 ${m.migration_id} ${m.channel} cutSeq=${report.cutSeq} ` +
          `源端实收 ${report.acceptedCount} 条${report.reused ? '（源端幂等复用边界）' : ''}`,
      );
    }
    return m;
  }

  /** 步骤 2：目标端按边界播种水位（幂等、单调） */
  async seed(migrationId: string): Promise<MigrationRow> {
    let m = this.require(migrationId);
    if (m.phase === 'fenced') {
      if (m.cut_seq === null) throw new Error(`migration ${migrationId} fenced 但缺少 cut_seq`);
      const body = {
        migrationId: m.migration_id,
        epoch: m.epoch,
        channel: m.channel,
        cutSeq: m.cut_seq,
        sourceId: m.from_receiver_id,
        sourcePort: m.from_port,
      };
      const report = await this.callReceiver<TargetSeedReport>(
        'seed-target', m.to_port, '/migrate/seed', body,
      );
      m = this.store.markMigrationSeeded(m.migration_id, report);
      log(
        'forwarder',
        `迁移 seed 完成 ${m.migration_id} ${m.channel} 目标端水位=${report.watermark} ` +
          `(cutSeq=${report.cutSeq})${report.reused ? '（目标端幂等复用）' : ''}`,
      );
    }
    return m;
  }

  /** 步骤 3：原子切路由并立即 rearm 该通道在途包 */
  async switch(migrationId: string): Promise<{
    migration: MigrationRow;
    route: ReturnType<ForwarderStore['getRoute']>;
    rearmedInflight: number;
    reused: boolean;
  }> {
    const m = this.require(migrationId);
    if (m.phase === 'seeded') {
      const { route, migration } = this.store.switchRoute(m, {
        switchedAt: Date.now(),
        epoch: m.epoch,
        from: `${m.from_receiver_id}:${m.from_port}`,
        to: `${m.to_receiver_id}:${m.to_port}`,
      });
      const rearmed = this.store.rearmInflightForChannel(m.channel, Date.now());
      log(
        'forwarder',
        `迁移路由已切 ${m.migration_id}: ${m.channel} -> ${m.to_receiver_id}:${m.to_port} ` +
          `(epoch=${m.epoch}, rearm 在途包 ${rearmed})`,
      );
      return { migration, route, rearmedInflight: rearmed, reused: false };
    }
    if (m.phase === 'routed' || m.phase === 'done') {
      // 崩溃在 switch 之后、complete 之前：路由已生效，仅补一次 rearm 并返回现状
      const rearmed = this.store.rearmInflightForChannel(m.channel, Date.now());
      return { migration: m, route: this.store.getRoute(m.channel), rearmedInflight: rearmed, reused: true };
    }
    throw new HttpError(409, `迁移 ${migrationId} 当前阶段 ${m.phase}，必须先完成 fence/seed 才能切路由`);
  }

  /** 步骤 4：收尾 */
  async complete(migrationId: string): Promise<MigrationRow> {
    const m = this.require(migrationId);
    if (m.phase === 'routed') {
      const done = this.store.completeMigration(migrationId);
      log('forwarder', `迁移完成 ${migrationId} ${done.channel} -> ${done.to_receiver_id}:${done.to_port}`);
      return done;
    }
    return m;
  }

  /** 一次性驱动全部剩余步骤（值班 CLI / 重启后续跑用）；每步幂等 */
  async advance(migrationId: string): Promise<{
    migration: MigrationRow;
    switch: Awaited<ReturnType<MigrationManager['switch']>>;
    routes: ReturnType<ForwarderStore['listEffectiveRoutes']>;
  }> {
    await this.fence(migrationId);
    await this.seed(migrationId);
    const sw = await this.switch(migrationId);
    const migration = await this.complete(migrationId);
    return { migration, switch: sw, routes: this.store.listEffectiveRoutes() };
  }

  private require(migrationId: string): MigrationRow {
    const m = this.store.getMigration(migrationId);
    if (!m) throw new HttpError(404, `migration ${migrationId} not found`);
    return m;
  }

  /**
   * 对接收端的迁移控制调用：连接类故障（接收端正在重启）短重试；
   * 业务错误（4xx/5xx）立即抛出由编排层记录，下一次 advance 幂等重试。
   */
  private async callReceiver<T>(
    tag: string,
    port: number,
    path: string,
    body: unknown,
    attempts = 8,
  ): Promise<T> {
    let lastErr: unknown;
    for (let i = 0; i < attempts; i++) {
      try {
        return await httpCall<T>('POST', port, path, body, 4000);
      } catch (e) {
        lastErr = e;
        if (e instanceof HttpCallError && e.status >= 400 && e.status < 500) throw e;
        const waitMs = 150 * (i + 1);
        log('forwarder', `${tag} 调用 ${port}${path} 暂失败，${waitMs}ms 后重试 (${i + 1}/${attempts}) :: ${(e as Error).message}`);
        await sleep(waitMs);
      }
    }
    throw lastErr as Error;
  }
}
