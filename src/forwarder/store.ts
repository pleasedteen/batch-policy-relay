import { DatabaseSync } from 'node:sqlite';
import { openDb, config } from '../common/config.ts';

const SCHEMA = `
CREATE TABLE IF NOT EXISTS channels (
  channel        TEXT PRIMARY KEY,
  spec_version    INTEGER NOT NULL,
  batch_size      INTEGER NOT NULL,
  -- ACK 水位：<= watermark 的记录已被接收端整包收下（在任何规格下都不会再被组包）
  watermark       INTEGER NOT NULL DEFAULT 0,
  updated_at      INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS records (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  channel     TEXT NOT NULL,
  seq         INTEGER NOT NULL,
  client_key  TEXT,
  payload     TEXT NOT NULL,
  created_at  INTEGER NOT NULL,
  UNIQUE(channel, seq)
);
-- 每通道只增不减的 seq 计数器：记录可随 ACK 清理，计数器永不回退，重启不重号
CREATE TABLE IF NOT EXISTS seq_counters (
  channel TEXT PRIMARY KEY,
  next_seq INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS packets (
  id            INTEGER PRIMARY KEY AUTOINCREMENT,
  packet_key    TEXT NOT NULL UNIQUE,
  channel       TEXT NOT NULL,
  spec_version  INTEGER NOT NULL,
  first_seq     INTEGER NOT NULL,
  last_seq      INTEGER NOT NULL,
  state         TEXT NOT NULL,          -- inflight | superseded | acked
  attempts      INTEGER NOT NULL DEFAULT 0,
  next_send_at  INTEGER NOT NULL,
  last_error    TEXT,
  created_at    INTEGER NOT NULL,
  updated_at    INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS packet_recs (
  packet_id INTEGER NOT NULL,
  record_id INTEGER NOT NULL,
  seq       INTEGER NOT NULL,
  PRIMARY KEY (packet_id, record_id)
);
-- 本地接收实例登记表（扩容出的新接收端先登记，再承接通道）
CREATE TABLE IF NOT EXISTS receiver_endpoints (
  id         TEXT PRIMARY KEY,          -- 如 recv-a / recv-b
  port       INTEGER NOT NULL,
  label      TEXT,
  created_at INTEGER NOT NULL
);
-- 通道级接收路由：没有行的通道走默认接收端（config.receiverPort），保证旧行为不变
CREATE TABLE IF NOT EXISTS receiver_routes (
  channel      TEXT PRIMARY KEY,
  receiver_id  TEXT NOT NULL,
  port         INTEGER NOT NULL,
  epoch        INTEGER NOT NULL DEFAULT 0,
  updated_at   INTEGER NOT NULL
);
-- 在线迁移状态机（全部持久化，转发端/接收端重启后可从任一步骤幂等续跑）
-- phase: created -> fenced(源端已拍边界并封闭) -> seeded(目标端已播种) -> routed(路由已切) -> done
CREATE TABLE IF NOT EXISTS migrations (
  migration_id     TEXT PRIMARY KEY,
  channel          TEXT NOT NULL,
  from_receiver_id TEXT NOT NULL,
  from_port        INTEGER NOT NULL,
  to_receiver_id   TEXT NOT NULL,
  to_port          INTEGER NOT NULL,
  epoch            INTEGER NOT NULL,
  phase            TEXT NOT NULL,
  cut_seq          INTEGER,
  fence_detail     TEXT,
  seed_detail      TEXT,
  route_detail     TEXT,
  last_error       TEXT,
  created_at       INTEGER NOT NULL,
  updated_at       INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_records_unassigned
  ON records(channel, seq);
CREATE INDEX IF NOT EXISTS idx_packets_channel_state
  ON packets(channel, state, next_send_at);
-- 到期在途包探测：按状态+到期时间走索引，避免随包历史增长而全表扫描
CREATE INDEX IF NOT EXISTS idx_packets_due
  ON packets(state, next_send_at);
CREATE INDEX IF NOT EXISTS idx_packet_recs_record ON packet_recs(record_id);
CREATE INDEX IF NOT EXISTS idx_migrations_channel ON migrations(channel, created_at);
`;

export interface ChannelRow {
  channel: string;
  spec_version: number;
  batch_size: number;
  watermark: number;
}

export interface PacketWithRecords {
  id: number;
  packetKey: string;
  channel: string;
  specVersion: number;
  firstSeq: number;
  lastSeq: number;
  seqs: number[];
  records: { seq: number; payload: string }[];
}

export interface ReceiverEndpointRow {
  id: string;
  port: number;
  label: string | null;
  created_at: number;
}

export interface RouteRow {
  channel: string;
  receiver_id: string;
  port: number;
  epoch: number;
  updated_at: number;
}

/** 发送时实际使用的接收端：显式路由优先，否则回退默认接收端（旧部署零改动） */
export interface EffectiveRoute {
  channel: string;
  receiverId: string;
  port: number;
  epoch: number;
  source: 'route' | 'default';
}

export type MigrationPhase = 'created' | 'fenced' | 'seeded' | 'routed' | 'done';

export interface MigrationRow {
  migration_id: string;
  channel: string;
  from_receiver_id: string;
  from_port: number;
  to_receiver_id: string;
  to_port: number;
  epoch: number;
  phase: MigrationPhase;
  cut_seq: number | null;
  fence_detail: string | null;
  seed_detail: string | null;
  route_detail: string | null;
  last_error: string | null;
  created_at: number;
  updated_at: number;
}

export class ForwarderStore {
  db: DatabaseSync = openDb('forwarder', SCHEMA);

  // ---- prepared statements ----
  private pGetChannel = this.db.prepare('SELECT * FROM channels WHERE channel=?');
  private pInsertChannel = this.db.prepare(
    'INSERT OR IGNORE INTO channels VALUES(?,?,?,0,?)',
  );
  private pMaxSeq = this.db.prepare('SELECT MAX(seq) m FROM records WHERE channel=?');
  private pInsertRec = this.db.prepare(
    'INSERT INTO records(channel, seq, client_key, payload, created_at) VALUES(?,?,?,?,?)',
  );
  private pGetCounter = this.db.prepare('SELECT next_seq FROM seq_counters WHERE channel=?');
  private pInsertCounter = this.db.prepare('INSERT INTO seq_counters VALUES(?,?)');
  private pBumpCounter = this.db.prepare('UPDATE seq_counters SET next_seq=? WHERE channel=?');
  private pListChannels = this.db.prepare('SELECT * FROM channels ORDER BY channel');
  private pInflightCount = this.db.prepare(
    "SELECT COUNT(*) c FROM packets WHERE channel=? AND state='inflight'",
  );
  private pSupersede = this.db.prepare(
    "UPDATE packets SET state='superseded', updated_at=? WHERE channel=? AND state='inflight'",
  );
  private pUnassigned = this.db.prepare(
    `SELECT r.id, r.seq FROM records r
     WHERE r.channel=? AND r.seq>(SELECT watermark FROM channels WHERE channel=r.channel)
       AND NOT EXISTS (SELECT 1 FROM packet_recs pr JOIN packets p ON p.id=pr.packet_id
                       WHERE pr.record_id=r.id AND p.state='inflight')
     ORDER BY r.seq LIMIT ?`,
  );
  private pInsertPacket = this.db.prepare(
    `INSERT INTO packets(packet_key, channel, spec_version, first_seq, last_seq, state, next_send_at, created_at, updated_at)
     VALUES(?,?,?,?,?, 'inflight', ?, ?, ?)`,
  );
  private pInsertLink = this.db.prepare('INSERT INTO packet_recs VALUES(?,?,?)');
  private pDuePacket = this.db.prepare(
    "SELECT * FROM packets WHERE state='inflight' AND next_send_at<=? ORDER BY next_send_at LIMIT 1",
  );
  private pRecsOfPacket = this.db.prepare(
    `SELECT r.seq, r.payload FROM packet_recs pr JOIN records r ON r.id=pr.record_id
     WHERE pr.packet_id=? ORDER BY r.seq`,
  );
  private pMarkAttempt = this.db.prepare(
    'UPDATE packets SET attempts=attempts+1, next_send_at=?, last_error=?, updated_at=? WHERE id=?',
  );
  private pGetPacketById = this.db.prepare('SELECT * FROM packets WHERE id=?');
  private pConfirmOne = this.db.prepare(
    "UPDATE packets SET state='acked', updated_at=? WHERE id=? AND state='inflight'",
  );
  /** 水位之后第一个仍在途的包（按首 seq）；用于乱序确认时重算连续水位 */
  private pFirstInflightAfterWm = this.db.prepare(
    "SELECT first_seq FROM packets WHERE channel=? AND state='inflight' AND first_seq>? ORDER BY first_seq LIMIT 1",
  );
  private pDeleteLinks = this.db.prepare('DELETE FROM packet_recs WHERE packet_id=?');
  private pDeleteRecs = this.db.prepare(
    'DELETE FROM records WHERE channel=? AND seq<=?',
  );
  private pSetWatermark = this.db.prepare(
    'UPDATE channels SET watermark=?, updated_at=? WHERE channel=?',
  );
  private pUpsertReceiver = this.db.prepare(
    `INSERT INTO receiver_endpoints(id, port, label, created_at) VALUES(?,?,?,?)
     ON CONFLICT(id) DO UPDATE SET port=excluded.port, label=COALESCE(excluded.label, receiver_endpoints.label)`,
  );
  private pListReceivers = this.db.prepare('SELECT * FROM receiver_endpoints ORDER BY id');
  private pGetRoute = this.db.prepare('SELECT * FROM receiver_routes WHERE channel=?');
  private pListRoutes = this.db.prepare('SELECT * FROM receiver_routes ORDER BY channel');
  private pUpsertRoute = this.db.prepare(
    `INSERT INTO receiver_routes(channel, receiver_id, port, epoch, updated_at) VALUES(?,?,?,?,?)
     ON CONFLICT(channel) DO UPDATE SET receiver_id=excluded.receiver_id, port=excluded.port,
       epoch=excluded.epoch, updated_at=excluded.updated_at`,
  );
  private pGetMigration = this.db.prepare('SELECT * FROM migrations WHERE migration_id=?');
  private pListMigrations = this.db.prepare('SELECT * FROM migrations ORDER BY created_at DESC, migration_id DESC');
  private pCountMigrationsChannel = this.db.prepare('SELECT COUNT(*) c FROM migrations WHERE channel=?');
  private pInsertMigration = this.db.prepare(
    `INSERT INTO migrations(migration_id, channel, from_receiver_id, from_port, to_receiver_id, to_port,
                            epoch, phase, created_at, updated_at)
     VALUES(?,?,?,?,?,?,?, 'created', ?, ?)`,
  );
  private pMarkMigration = this.db.prepare(
    `UPDATE migrations SET phase=?, cut_seq=COALESCE(?, cut_seq), fence_detail=COALESCE(?, fence_detail),
       seed_detail=COALESCE(?, seed_detail), route_detail=COALESCE(?, route_detail),
       last_error=?, updated_at=? WHERE migration_id=?`,
  );
  private pSetMigrationError = this.db.prepare(
    'UPDATE migrations SET last_error=?, updated_at=? WHERE migration_id=?',
  );
  private pRearmChannel = this.db.prepare(
    "UPDATE packets SET next_send_at=?, attempts=0, last_error=NULL, updated_at=? WHERE state='inflight' AND channel=?",
  );

  constructor() {
    // db 已在字段声明处初始化；保留构造函数便于未来扩展
  }

  /** 记录先落盘。返回该通道内的全局连续 seq（持久化自增，重启不回退、不重复） */
  ingest(channel: string, payload: string, clientKey: string | null, defaultBatchSize: number): number {
    return this.ingestMany(channel, [payload], clientKey, defaultBatchSize).at(-1)!;
  }

  /** 批量落盘，单事务；返回本批分配到的连续 seq（seq 来自只增计数器，绝不重号） */
  ingestMany(channel: string, payloads: string[], clientKey: string | null, defaultBatchSize: number): number[] {
    const now = Date.now();
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const ch = this.pGetChannel.get(channel) as unknown as ChannelRow | undefined;
      if (!ch) {
        this.pInsertChannel.run(channel, 1, defaultBatchSize, now);
      }
      const counterRow = this.pGetCounter.get(channel) as { next_seq: number } | undefined;
      let seq = counterRow?.next_seq ?? 1;
      // 兼容旧库：计数器缺失时，以盘上最大 seq +1 为起点（历史记录已清理的情况由水位兜底）
      if (!counterRow) {
        const maxRow = this.pMaxSeq.get(channel) as { m: number | null };
        const ch2 = this.pGetChannel.get(channel) as unknown as ChannelRow;
        seq = Math.max(maxRow?.m ?? 0, ch2.watermark) + 1;
        this.pInsertCounter.run(channel, seq + payloads.length);
      } else {
        this.pBumpCounter.run(seq + payloads.length, channel);
      }
      const start = seq;
      const seqs: number[] = [];
      for (const payload of payloads) {
        this.pInsertRec.run(channel, seq, clientKey, payload, now);
        seqs.push(seq);
        seq += 1;
      }
      this.db.exec('COMMIT');
      if (seqs[0] !== start) throw new Error('seq 分配内部错误');
      return seqs;
    } catch (e) {
      this.db.exec('ROLLBACK');
      throw e;
    }
  }

  getChannel(channel: string): ChannelRow | undefined {
    return this.pGetChannel.get(channel) as unknown as ChannelRow | undefined;
  }

  /** 幂等注册：通道已存在则保持当前规格不动（绝不覆盖运行中的规格） */
  registerChannel(channel: string, batchSize: number): { created: boolean; batchSize: number } {
    const now = Date.now();
    const existing = this.pGetChannel.get(channel) as unknown as ChannelRow | undefined;
    if (existing) return { created: false, batchSize: existing.batch_size };
    this.pInsertChannel.run(channel, 1, batchSize, now);
    return { created: true, batchSize };
  }

  listChannels(): ChannelRow[] {
    return this.pListChannels.all() as unknown as ChannelRow[];
  }

  // ---- 接收端注册表与通道路由（在线迁移的路由面） ----

  upsertReceiver(id: string, port: number, label?: string | null): ReceiverEndpointRow {
    const now = Date.now();
    this.pUpsertReceiver.run(id, port, label ?? null, now);
    const row = this.pListReceivers.all().find((r) => (r as unknown as ReceiverEndpointRow).id === id);
    return row as unknown as ReceiverEndpointRow;
  }

  listReceivers(): ReceiverEndpointRow[] {
    return this.pListReceivers.all() as unknown as ReceiverEndpointRow[];
  }

  getRoute(channel: string): RouteRow | undefined {
    return this.pGetRoute.get(channel) as unknown as RouteRow | undefined;
  }

  /** 发送解析：显式通道路由优先；否则走默认接收端（config.receiverPort，旧单接收端部署完全不变） */
  routeFor(channel: string): EffectiveRoute {
    const r = this.getRoute(channel);
    if (r) return { channel, receiverId: r.receiver_id, port: r.port, epoch: r.epoch, source: 'route' };
    return { channel, receiverId: 'default', port: config.receiverPort, epoch: 0, source: 'default' };
  }

  /** 所有已登记通道的生效路由（验证输出“路由前后”用），含尚未建路由行、走默认端的通道 */
  listEffectiveRoutes(): EffectiveRoute[] {
    return this.listChannels().map((c) => this.routeFor(c.channel));
  }

  listRouteRows(): RouteRow[] {
    return this.pListRoutes.all() as unknown as RouteRow[];
  }

  // ---- 迁移状态机（持久化、可重启续跑） ----

  getMigration(migrationId: string): MigrationRow | undefined {
    return this.pGetMigration.get(migrationId) as unknown as MigrationRow | undefined;
  }

  listMigrations(channel?: string): MigrationRow[] {
    const rows = this.pListMigrations.all() as unknown as MigrationRow[];
    return channel ? rows.filter((m) => m.channel === channel) : rows;
  }

  /**
   * 创建一次通道在线迁移：只登记目标端与迁移单，**绝不改路由**——
   * 目标端就绪前后、甚至整个交接期间，通道仍按原路由投递到源端。
   */
  createMigration(args: {
    channel: string;
    toReceiverId: string;
    toPort: number;
    label?: string;
    migrationId?: string;
    epoch?: number;
  }): MigrationRow {
    const now = Date.now();
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const ch = this.pGetChannel.get(args.channel) as unknown as ChannelRow | undefined;
      if (!ch) throw new Error(`unknown channel ${args.channel}：请先注册通道再迁移`);
      this.pUpsertReceiver.run(args.toReceiverId, args.toPort, args.label ?? null, now);
      const from = this.routeFor(args.channel);
      const n = (this.pCountMigrationsChannel.get(args.channel) as { c: number }).c;
      const migrationId = args.migrationId ??
        `mig-${args.channel}-${now.toString(36)}-${Math.random().toString(36).slice(2, 7)}`;
      const epoch = Number.isInteger(args.epoch) ? (args.epoch as number) : n + 1;
      this.pInsertMigration.run(
        migrationId, args.channel, from.receiverId, from.port,
        args.toReceiverId, args.toPort, epoch, now, now,
      );
      this.db.exec('COMMIT');
      const row = this.getMigration(migrationId);
      if (!row) throw new Error('migration insert failed');
      return row;
    } catch (e) {
      this.db.exec('ROLLBACK');
      throw e;
    }
  }

  /** 记录源端栅栏结果（含权威 cutSeq 与完整边界报告，重启后可直接复用） */
  markMigrationFenced(id: string, cutSeq: number, fenceDetail: unknown): MigrationRow {
    const now = Date.now();
    this.pMarkMigration.run('fenced', cutSeq, JSON.stringify(fenceDetail), null, null, null, now, id);
    return this.requireMigration(id);
  }

  /** 记录目标端播种结果 */
  markMigrationSeeded(id: string, seedDetail: unknown): MigrationRow {
    const now = Date.now();
    this.pMarkMigration.run('seeded', null, null, JSON.stringify(seedDetail), null, null, now, id);
    return this.requireMigration(id);
  }

  /**
   * 切路由（一个事务）：通道路由原子指向目标接收端，迁移单进入 routed。
   * 随后由调用方 rearm 该通道在途包，使其立刻按新路由续投。
   */
  switchRoute(m: MigrationRow, routeDetail: unknown): { route: RouteRow; migration: MigrationRow } {
    const now = Date.now();
    this.db.exec('BEGIN IMMEDIATE');
    try {
      this.pUpsertRoute.run(m.channel, m.to_receiver_id, m.to_port, m.epoch, now);
      this.pMarkMigration.run(
        'routed', null, null, null, JSON.stringify(routeDetail), null, now, m.migration_id,
      );
      this.db.exec('COMMIT');
      return { route: this.getRoute(m.channel) as RouteRow, migration: this.requireMigration(m.migration_id) };
    } catch (e) {
      this.db.exec('ROLLBACK');
      throw e;
    }
  }

  completeMigration(id: string): MigrationRow {
    const now = Date.now();
    this.pMarkMigration.run('done', null, null, null, null, null, now, id);
    return this.requireMigration(id);
  }

  setMigrationError(id: string, err: string): void {
    this.pSetMigrationError.run(err.slice(0, 1000), Date.now(), id);
  }

  private requireMigration(id: string): MigrationRow {
    const m = this.getMigration(id);
    if (!m) throw new Error(`migration ${id} not found`);
    return m;
  }

  /** 故障恢复 / 切路由后：某通道全部在途包立即到期、清零退避，按新路由第一时间续投 */
  rearmInflightForChannel(channel: string, now: number): number {
    const info = this.pRearmChannel.run(now, now, channel);
    return Number(info.changes ?? 0);
  }

  /**
   * 切换通道规格：更新规格，并把该通道所有在途旧包置为 superseded。
   * 下一个 tick 起，这些旧包占用的记录会按新规格重新组包；已 acked 的包保持原样。
   * 返回被作废的在途包数。
   */
  applySpec(channel: string, batchSize: number): { specVersion: number; superseded: number } {
    const now = Date.now();
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const ch = this.pGetChannel.get(channel) as unknown as ChannelRow | undefined;
      if (!ch) this.pInsertChannel.run(channel, 1, batchSize, now);
      const cur = this.pGetChannel.get(channel) as unknown as ChannelRow;
      const nextVersion = cur.spec_version + 1;
      this.db
        .prepare('UPDATE channels SET spec_version=?, batch_size=?, updated_at=? WHERE channel=?')
        .run(nextVersion, batchSize, now, channel);
      const info = this.pSupersede.run(now, channel);
      this.db.exec('COMMIT');
      return { specVersion: nextVersion, superseded: Number(info.changes ?? 0) };
    } catch (e) {
      this.db.exec('ROLLBACK');
      throw e;
    }
  }

  inflightCount(channel: string): number {
    return Number((this.pInflightCount.get(channel) as { c: number }).c);
  }

  /**
   * 按当前规格组包：取水位之上、未被任何在途包占用的连续记录，
   * 最多 batchSize 条（force 时允许不足一包）。检查条数与窗口数同阶，与历史/积压总量无关。
   */
  buildPacket(channel: string, force: boolean): boolean {
    const ch = this.pGetChannel.get(channel) as unknown as ChannelRow | undefined;
    if (!ch) return false;
    const now = Date.now();
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const rows = this.pUnassigned.all(channel, ch.batch_size) as { id: number; seq: number }[];
      if (rows.length === 0) {
        this.db.exec('COMMIT');
        return false;
      }
      if (!force && rows.length < ch.batch_size) {
        // 尾部不足一包，等后续记录或人工 flush
        this.db.exec('COMMIT');
        return false;
      }
      const firstSeq = rows[0].seq;
      const lastSeq = rows[rows.length - 1].seq;
      const packetKey = `${channel}:v${ch.spec_version}:${firstSeq}-${lastSeq}:${now.toString(36)}`;
      const info = this.pInsertPacket.run(
        packetKey, channel, ch.spec_version, firstSeq, lastSeq, now, now, now,
      );
      const packetId = Number(info.lastInsertRowid);
      for (const r of rows) this.pInsertLink.run(packetId, r.id, r.seq);
      this.db.exec('COMMIT');
      return true;
    } catch (e) {
      this.db.exec('ROLLBACK');
      throw e;
    }
  }

  /** 取一个到期的在途包（含完整记录），用于发送/重试。无则返回 undefined。 */
  nextDuePacket(now: number): PacketWithRecords | undefined {
    const row = this.pDuePacket.get(now) as
      | { id: number; packet_key: string; channel: string; spec_version: number;
          first_seq: number; last_seq: number }
      | undefined;
    if (!row) return undefined;
    const recs = this.pRecsOfPacket.all(row.id) as { seq: number; payload: string }[];
    return {
      id: row.id,
      packetKey: row.packet_key,
      channel: row.channel,
      specVersion: row.spec_version,
      firstSeq: row.first_seq,
      lastSeq: row.last_seq,
      seqs: recs.map((r) => r.seq),
      records: recs,
    };
  }

  markAttempt(packetId: number, nextSendAt: number, error: string | null): void {
    this.pMarkAttempt.run(nextSendAt, error, Date.now(), packetId);
  }

  /** 故障恢复：所有在途包立即到期、清零退避与失败计数，恢复后第一时间续投 */
  rearmInflight(now: number): number {
    const info = this.db
      .prepare("UPDATE packets SET next_send_at=?, attempts=0, last_error=NULL, updated_at=? WHERE state='inflight'")
      .run(now, now);
    return Number(info.changes ?? 0);
  }

  /**
   * 确认“某一个包”已被接收端完整收下。只动这个包，绝不因外部全局水位误判：
   *  1. 该在途包置 acked，删其链接
   *  2. 水位 = 剩余在途包最小 first_seq - 1（即所有未确认包之前的连续位置），只增不减
   *  3. 删除水位之内已确认的落盘记录
   */
  confirmPacket(packetId: number): { advancedTo: number; removed: number; confirmed: boolean } {
    const now = Date.now();
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const pkt = this.pGetPacketById.get(packetId) as
        | { channel: string; state: string; last_seq: number } | undefined;
      if (!pkt) {
        this.db.exec('COMMIT');
        return { advancedTo: 0, removed: 0, confirmed: false };
      }
      const ch = this.pGetChannel.get(pkt.channel) as unknown as ChannelRow;
      const info = this.pConfirmOne.run(now, packetId);
      const confirmed = Number(info.changes ?? 0) > 0;
      if (confirmed) this.pDeleteLinks.run(packetId);

      // 重算“连续确认水位”：从当前水位往后，第一个仍在途的包之前都已确认。
      // 不能用 MIN(inflight)-1，因为包可能乱序确认，必须以当前水位为起点找首个缺口。
      const gap = this.pFirstInflightAfterWm.get(pkt.channel, ch.watermark) as
        | { first_seq: number } | undefined;
      let candidate: number;
      if (gap) {
        candidate = gap.first_seq - 1;
      } else {
        // 水位之后没有任何在途包：水位可推进到该通道最大的已确认位置
        const maxAcked = this.db
          .prepare("SELECT MAX(last_seq) m FROM packets WHERE channel=? AND state='acked' AND last_seq>?")
          .get(pkt.channel, ch.watermark) as { m: number | null };
        candidate = maxAcked?.m ?? ch.watermark;
      }
      const advancedTo = Math.max(ch.watermark, candidate);
      let removed = 0;
      if (advancedTo > ch.watermark) {
        const del = this.pDeleteRecs.run(pkt.channel, advancedTo);
        removed = Number(del.changes ?? 0);
        this.pSetWatermark.run(advancedTo, now, pkt.channel);
      }
      this.db.exec('COMMIT');
      return { advancedTo, removed, confirmed };
    } catch (e) {
      this.db.exec('ROLLBACK');
      throw e;
    }
  }

  stats() {
    const channels = this.listChannels().map((c) => {
      const pending = (this.db
        .prepare(
          `SELECT COUNT(*) c FROM records r
           WHERE r.channel=? AND r.seq>(SELECT watermark FROM channels WHERE channel=r.channel)`,
        )
        .get(c.channel) as { c: number }).c;
      const inflight = this.inflightCount(c.channel);
      const superseded = (this.db
        .prepare("SELECT COUNT(*) c FROM packets WHERE channel=? AND state='superseded'")
        .get(c.channel) as { c: number }).c;
      const acked = (this.db
        .prepare("SELECT COUNT(*) c FROM packets WHERE channel=? AND state='acked'")
        .get(c.channel) as { c: number }).c;
      return {
        channel: c.channel,
        specVersion: c.spec_version,
        batchSize: c.batch_size,
        watermark: c.watermark,
        pendingRecords: pending,
        inflightPackets: inflight,
        supersededPackets: superseded,
        ackedPackets: acked,
      };
    });
    return { channels };
  }

  /** 验证/排查用：导出某通道仍在盘上（未 ACK）的记录 seq */
  pendingSeqs(channel: string): number[] {
    const rows = this.db
      .prepare('SELECT seq FROM records WHERE channel=? ORDER BY seq')
      .all(channel) as { seq: number }[];
    return rows.map((r) => r.seq);
  }

  /** 有界性自检：重复执行“续传位置探测”查询，返回平均耗时（微秒）与盘上记录量 */
  benchBuildProbe(channel: string, iterations = 200): { avgUs: number; recordsOnDisk: number; batchSize: number } {
    const ch = this.pGetChannel.get(channel) as unknown as ChannelRow | undefined;
    if (!ch) throw new Error(`unknown channel ${channel}`);
    const count = (this.db
      .prepare('SELECT COUNT(*) c FROM records WHERE channel=?')
      .get(channel) as { c: number }).c;
    const t0 = process.hrtime.bigint();
    for (let i = 0; i < iterations; i++) this.pUnassigned.all(channel, ch.batch_size);
    const elapsedUs = Number(process.hrtime.bigint() - t0) / 1000;
    return { avgUs: elapsedUs / iterations, recordsOnDisk: count, batchSize: ch.batch_size };
  }

  queryPlans(): { name: string; detail: string }[] {
    const probes: [string, string][] = [
      ['unassigned_scan', this.pUnassigned.sourceSQL ?? ''],
      ['due_packet', this.pDuePacket.sourceSQL ?? ''],
    ];
    const out: { name: string; detail: string }[] = [];
    for (const [name, sql] of probes) {
      const rows = this.db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all() as { detail: string }[];
      out.push({ name, detail: rows.map((r) => r.detail).join('; ') });
    }
    return out;
  }
}
