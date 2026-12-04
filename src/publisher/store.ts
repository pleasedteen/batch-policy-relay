import { DatabaseSync } from 'node:sqlite';
import { openDb } from '../common/config.ts';

const SCHEMA = `
CREATE TABLE IF NOT EXISTS channels (
  channel     TEXT PRIMARY KEY,
  group_name  TEXT NOT NULL,
  cur_version INTEGER NOT NULL,       -- 最近一次成功下发到转发服务的规格版本（本地视角）
  batch_size  INTEGER NOT NULL,
  updated_at  INTEGER NOT NULL
);
-- 每次成功切换留一个回退点；回退即回到上一个回退点
CREATE TABLE IF NOT EXISTS rollback_points (
  id         INTEGER PRIMARY KEY AUTOINCREMENT,
  channel    TEXT NOT NULL,
  version    INTEGER NOT NULL,        -- 切换后的版本
  batch_size INTEGER NOT NULL,        -- 切换前的 batchSize
  created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS batches (
  id           INTEGER PRIMARY KEY AUTOINCREMENT,
  kind         TEXT NOT NULL,           -- publish | rollback
  group_name   TEXT NOT NULL,
  state        TEXT NOT NULL,           -- pending | running | paused | done | failed
  note         TEXT,
  materialized INTEGER NOT NULL DEFAULT 1, -- 回退批次延迟物化：排队期间为 0，轮到队首时才展开单项
  created_at   INTEGER NOT NULL,
  updated_at   INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS batch_items (
  id         INTEGER PRIMARY KEY AUTOINCREMENT,
  batch_id   INTEGER NOT NULL,
  channel    TEXT NOT NULL,
  from_spec  INTEGER,
  to_spec    INTEGER NOT NULL,
  state      TEXT NOT NULL,           -- pending | switching | done | failed
  -- 每个单项的稳定幂等键：转发端据此去重，崩溃重试同一单项不会二次推进规格版本
  op_key     TEXT,
  -- 完成守卫：转发端已生效但本进程崩溃时，重启重试只补记账，不重复记录/消费回退点
  completed  INTEGER NOT NULL DEFAULT 0,
  attempts   INTEGER NOT NULL DEFAULT 0,
  last_error TEXT,
  updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_items_batch ON batch_items(batch_id, id);
CREATE INDEX IF NOT EXISTS idx_points_channel ON rollback_points(channel, id);
CREATE TABLE IF NOT EXISTS paused_groups (
  group_name TEXT PRIMARY KEY,
  reason     TEXT,
  paused_at  INTEGER NOT NULL
);
`;

/**
 * 兼容旧库并补齐派生对象：
 *  - 老库没有 op_key/completed/materialized 列，用 ALTER 补上
 *  - 幂等键唯一索引依赖 op_key，统一在这里创建（新库此时列也已就绪）
 */
function migrate(db: DatabaseSync): void {
  const itemCols = (db.prepare('PRAGMA table_info(batch_items)').all() as { name: string }[]).map((c) => c.name);
  if (!itemCols.includes('op_key')) db.exec('ALTER TABLE batch_items ADD COLUMN op_key TEXT');
  if (!itemCols.includes('completed')) db.exec('ALTER TABLE batch_items ADD COLUMN completed INTEGER NOT NULL DEFAULT 0');
  const batchCols = (db.prepare('PRAGMA table_info(batches)').all() as { name: string }[]).map((c) => c.name);
  if (!batchCols.includes('materialized')) db.exec('ALTER TABLE batches ADD COLUMN materialized INTEGER NOT NULL DEFAULT 1');
  db.exec('CREATE UNIQUE INDEX IF NOT EXISTS idx_items_op_key ON batch_items(op_key) WHERE op_key IS NOT NULL');
}

export interface ChannelMeta {
  channel: string;
  group_name: string;
  cur_version: number;
  batch_size: number;
}

export interface BatchItemRow {
  id: number;
  batch_id: number;
  channel: string;
  from_spec: number | null;
  to_spec: number;
  state: 'pending' | 'switching' | 'done' | 'failed';
  op_key: string | null;
  completed: number;
  attempts: number;
  last_error: string | null;
  updated_at: number;
}

/** 打开发布端库并立即完成迁移：必须在任何 prepared statement 字段初始化之前执行 */
function openPublisherDb(): DatabaseSync {
  const db = openDb('publisher', SCHEMA);
  migrate(db);
  return db;
}

export class PublisherStore {
  db: DatabaseSync = openPublisherDb();
  private pGetChannel = this.db.prepare('SELECT * FROM channels WHERE channel=?');
  private pUpsertChannel = this.db.prepare(
    `INSERT INTO channels(channel, group_name, cur_version, batch_size, updated_at) VALUES(?,?,?,?,?)
     ON CONFLICT(channel) DO UPDATE SET group_name=excluded.group_name,
       cur_version=excluded.cur_version, batch_size=excluded.batch_size, updated_at=excluded.updated_at`,
  );
  private pInsertBatch = this.db.prepare(
    'INSERT INTO batches(kind, group_name, state, note, materialized, created_at, updated_at) VALUES(?,?,?,?,?,?,?)',
  );
  private pInsertItem = this.db.prepare(
    'INSERT INTO batch_items(batch_id, channel, from_spec, to_spec, state, op_key, updated_at) VALUES(?,?,?,?,?,?,?)',
  );
  private pPendingItems = this.db.prepare(
    `SELECT bi.* FROM batch_items bi JOIN batches b ON b.id=bi.batch_id
     WHERE b.group_name=? AND bi.state='pending' ORDER BY bi.batch_id, bi.id`,
  );
  private pActiveBatches = this.db.prepare(
    "SELECT * FROM batches WHERE state IN ('pending','running','paused') ORDER BY id",
  );
  private pSetBatchState = this.db.prepare(
    'UPDATE batches SET state=?, updated_at=? WHERE id=?',
  );
  private pGetBatch = this.db.prepare('SELECT * FROM batches WHERE id=?');
  private pItemsOf = this.db.prepare('SELECT * FROM batch_items WHERE batch_id=? ORDER BY id');
  private pSetItem = this.db.prepare(
    'UPDATE batch_items SET state=?, attempts=attempts+1, last_error=?, updated_at=? WHERE id=?',
  );
  private pFinishItem = this.db.prepare(
    'UPDATE batch_items SET state=?, last_error=NULL, updated_at=? WHERE id=?',
  );
  private pStaleSwitching = this.db.prepare(
    `SELECT bi.* FROM batch_items bi JOIN batches b ON b.id=bi.batch_id
     WHERE b.state IN ('pending','running','paused') AND bi.state='switching'`,
  );
  private pLastPoint = this.db.prepare(
    'SELECT * FROM rollback_points WHERE channel=? ORDER BY id DESC LIMIT 1',
  );
  private pInsertPoint = this.db.prepare(
    'INSERT INTO rollback_points(channel, version, batch_size, created_at) VALUES(?,?,?,?)',
  );
  private pDeletePoint = this.db.prepare('DELETE FROM rollback_points WHERE id=?');

  constructor() {
    // db 字段初始化器已完成建表与迁移，此处无需再处理
  }

  upsertChannel(channel: string, group: string, batchSize: number): void {
    const now = Date.now();
    const cur = this.pGetChannel.get(channel) as unknown as ChannelMeta | undefined;
    this.pUpsertChannel.run(channel, group, cur?.cur_version ?? 0, cur?.batch_size ?? batchSize, now);
  }

  listChannels(): ChannelMeta[] {
    return this.db.prepare('SELECT * FROM channels ORDER BY group_name, channel').all() as unknown as ChannelMeta[];
  }

  listGroups(): { group_name: string; channels: number }[] {
    return this.db
      .prepare('SELECT group_name, COUNT(*) channels FROM channels GROUP BY group_name ORDER BY group_name')
      .all() as { group_name: string; channels: number }[];
  }

  /** 创建一个发布批次（同组内未完成批次会排队，暂停只拦住还没启动的批次） */
  createPublishBatch(group: string, items: { channel: string; toSpec: number }[], note?: string): number {
    const now = Date.now();
    this.db.exec('BEGIN IMMEDIATE');
    try {
      for (const it of items) {
        if (!Number.isInteger(it.toSpec) || it.toSpec <= 0) throw new Error(`bad batchSize for ${it.channel}`);
        const ch = this.pGetChannel.get(it.channel) as unknown as ChannelMeta | undefined;
        if (!ch) throw new Error(`unknown channel ${it.channel}; register it first`);
        if (ch.group_name !== group) throw new Error(`channel ${it.channel} not in group ${group}`);
      }
      const info = this.pInsertBatch.run('publish', group, 'pending', note ?? null, 1, now, now);
      const batchId = Number(info.lastInsertRowid);
      for (const it of items) {
        const ch = this.pGetChannel.get(it.channel) as unknown as ChannelMeta | undefined;
        // 稳定幂等键：单项重试/崩溃恢复都携带同一个键，转发端只推进一次版本
        const opKey = `pub:b${batchId}:${it.channel}`;
        this.pInsertItem.run(batchId, it.channel, ch?.cur_version ?? 0, it.toSpec, 'pending', opKey, now);
      }
      this.db.exec('COMMIT');
      return batchId;
    } catch (e) {
      this.db.exec('ROLLBACK');
      throw e;
    }
  }

  /**
   * 创建回退批次（延迟物化）：此刻只登记批次并排在同组队尾，不展开单项。
   * 等它成为同组最早的活动批次（前序发布已实际切换完成）时，再按“那一刻”的
   * 回退点与通道实际规格物化，保证回退目标 = 前序发布实际切换前在转发端生效的规格。
   */
  createRollbackBatch(group: string, note?: string): { batchId: number; skipped: string[] } {
    const now = Date.now();
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const info = this.pInsertBatch.run('rollback', group, 'pending', note ?? null, 0, now, now);
      const batchId = Number(info.lastInsertRowid);
      this.db.exec('COMMIT');
      return { batchId, skipped: [] };
    } catch (e) {
      this.db.exec('ROLLBACK');
      throw e;
    }
  }

  /**
   * 物化回退批次：把组内各通道切回各自最近一次发布前规格。
   * 只在该批次成为同组最早活动批次时由调度器调用一次（materialized 守卫保证幂等）。
   * 回退点不存在、或当前规格已等于发布前规格的通道跳过（无需切换）。
   */
  materializeRollback(batchId: number): { materialized: boolean; skipped: string[]; items: number } {
    const now = Date.now();
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const batch = this.pGetBatch.get(batchId) as
        | { id: number; kind: string; group_name: string; materialized: number } | undefined;
      if (!batch || batch.kind !== 'rollback') throw new Error(`batch #${batchId} is not a rollback batch`);
      if (batch.materialized === 1) {
        this.db.exec('COMMIT');
        return { materialized: false, skipped: [], items: (this.pItemsOf.all(batchId) as unknown[]).length };
      }
      const channels = this.db
        .prepare('SELECT channel FROM channels WHERE group_name=? ORDER BY channel')
        .all(batch.group_name) as { channel: string }[];
      const skipped: string[] = [];
      let items = 0;
      for (const { channel } of channels) {
        const point = this.pLastPoint.get(channel) as
          | { id: number; version: number; batch_size: number } | undefined;
        const ch = this.pGetChannel.get(channel) as unknown as ChannelMeta;
        if (!point || point.batch_size === ch.batch_size) {
          skipped.push(channel); // 没有历史点，或当前规格就等于发布前规格
          continue;
        }
        const opKey = `rb:b${batchId}:${channel}`;
        this.pInsertItem.run(batchId, channel, ch.cur_version, point.batch_size, 'pending', opKey, now);
        items += 1;
      }
      this.db
        .prepare('UPDATE batches SET materialized=1, updated_at=? WHERE id=?')
        .run(now, batchId);
      this.db.exec('COMMIT');
      return { materialized: true, skipped, items };
    } catch (e) {
      this.db.exec('ROLLBACK');
      throw e;
    }
  }

  activeBatches() {
    return this.pActiveBatches.all();
  }

  /** 是否存在同组内更早（id 更小）的活动批次——同组 FIFO 排队判定 */
  hasEarlierActiveBatch(group: string, batchId: number): boolean {
    const row = this.db
      .prepare(
        "SELECT 1 FROM batches WHERE group_name=? AND id<? AND state IN ('pending','running','paused') LIMIT 1",
      )
      .get(group, batchId);
    return row !== undefined;
  }

  getBatch(id: number) {
    return this.pGetBatch.get(id);
  }

  itemsOf(batchId: number): BatchItemRow[] {
    return this.pItemsOf.all(batchId) as unknown as BatchItemRow[];
  }

  /** 组视角的待办（暂停判定只看这里，不碰转发服务：记录照常接收和投递） */
  pendingItems(group: string): BatchItemRow[] {
    return this.pPendingItems.all(group) as unknown as BatchItemRow[];
  }

  setBatchState(id: number, state: string): void {
    this.pSetBatchState.run(state, Date.now(), id);
  }

  markItem(id: number, state: BatchItemRow['state'], error: string | null): void {
    this.pSetItem.run(state, error, Date.now(), id);
  }

  /** 标记单项完成（不重复累加 attempts） */
  markItemDone(id: number): void {
    this.pFinishItem.run('done', Date.now(), id);
  }

  /** 重启恢复：上次崩溃在 switching 中途的单项，回到 pending 重新驱动，保证不丢批次 */
  recoverStaleSwitching(): number {
    const rows = this.pStaleSwitching.all() as unknown as BatchItemRow[];
    for (const r of rows) {
      this.db
        .prepare("UPDATE batch_items SET state='pending', updated_at=? WHERE id=?")
        .run(Date.now(), r.id);
    }
    return rows.length;
  }

  /** 失败单项回到 pending 由后续节拍重试（attempts 已在 markItem 时累加） */
  requeueFailed(id: number): void {
    this.db
      .prepare("UPDATE batch_items SET state='pending', updated_at=? WHERE id=? AND state='failed'")
      .run(Date.now(), id);
  }

  isPaused(group: string): boolean {
    return this.db.prepare('SELECT 1 FROM paused_groups WHERE group_name=?').get(group) !== undefined;
  }

  pauseGroup(group: string, reason?: string): boolean {
    const info = this.db
      .prepare('INSERT OR IGNORE INTO paused_groups VALUES(?,?,?)')
      .run(group, reason ?? null, Date.now());
    return Number(info.changes ?? 0) > 0;
  }

  resumeGroup(group: string): boolean {
    const info = this.db.prepare('DELETE FROM paused_groups WHERE group_name=?').run(group);
    return Number(info.changes ?? 0) > 0;
  }

  listPaused(): { group_name: string; reason: string | null; paused_at: number }[] {
    return this.db.prepare('SELECT * FROM paused_groups ORDER BY group_name').all() as any;
  }

  /** 初始规格已同步到转发服务，记下转发端规格版本，避免重复对账 */
  markReconciled(channel: string, specVersion: number): void {
    this.db
      .prepare('UPDATE channels SET cur_version=? WHERE channel=? AND cur_version=0')
      .run(specVersion, channel);
  }

  /**
   * 单项切换成功后的记账（单事务、幂等）。
   *
   * 崩溃窗口：转发端规格已生效（版本只推进一次，由转发端 opKey 去重保证），
   * 但发布端还没记账就重启。重试拿到的是转发端回放的同一版本，本方法靠 completed
   * 守卫保证：
   *  - 发布单项：回退点只记录一次（记录该通道“发布前规格”）
   *  - 回退单项：回退点只消费一次
   *  - 通道 cur_version / batch_size 与转发端实际版本对齐，且只推进一次
   */
  completeItem(item: BatchItemRow, forwarderSpecVersion: number): { alreadyCompleted: boolean } {
    const now = Date.now();
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const live = this.db
        .prepare('SELECT * FROM batch_items WHERE id=?')
        .get(item.id) as unknown as BatchItemRow;
      if (!live) throw new Error(`batch item #${item.id} vanished`);
      if (live.completed === 1) {
        // 上次其实已记账完成，只是 done 标记/响应前崩溃：绝不重复记录或消费回退点
        this.db.exec('COMMIT');
        return { alreadyCompleted: true };
      }
      const ch = this.pGetChannel.get(item.channel) as unknown as ChannelMeta;
      const kind = (this.pGetBatch.get(item.batch_id) as { kind: string }).kind;
      if (kind === 'publish') {
        // 记录“发布前规格”，供回退使用；同一通道连续发布时每个版本各留一点
        this.pInsertPoint.run(item.channel, forwarderSpecVersion, ch.batch_size, now);
      } else {
        // 回退成功：消费掉最近的回退点（只消费一次）
        const point = this.pLastPoint.get(item.channel) as { id: number } | undefined;
        if (point) this.pDeletePoint.run(point.id);
      }
      this.pUpsertChannel.run(item.channel, ch.group_name, forwarderSpecVersion, item.to_spec, now);
      this.db
        .prepare('UPDATE batch_items SET completed=1, state=?, last_error=NULL, updated_at=? WHERE id=?')
        .run('done', now, item.id);
      this.db.exec('COMMIT');
      return { alreadyCompleted: false };
    } catch (e) {
      this.db.exec('ROLLBACK');
      throw e;
    }
  }

  /** 回退点只读视图（doctor 核对与调试用） */
  rollbackPoints(): { id: number; channel: string; version: number; batch_size: number; created_at: number }[] {
    return this.db
      .prepare('SELECT * FROM rollback_points ORDER BY channel, id')
      .all() as { id: number; channel: string; version: number; batch_size: number; created_at: number }[];
  }

  progress(batchId: number) {
    const b = this.pGetBatch.get(batchId) as
      | { id: number; kind: string; group_name: string; state: string; note: string | null; created_at: number } | undefined;
    if (!b) return undefined;
    const items = this.itemsOf(batchId);
    const counts = { pending: 0, switching: 0, done: 0, failed: 0 };
    for (const it of items) counts[it.state]++;
    return { batch: b, items, counts, total: items.length };
  }
}
