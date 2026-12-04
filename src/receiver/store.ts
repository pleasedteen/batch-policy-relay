import { DatabaseSync } from 'node:sqlite';
import { openDb } from '../common/config.ts';

const SCHEMA = `
CREATE TABLE IF NOT EXISTS accepted (
  channel    TEXT NOT NULL,
  seq        INTEGER NOT NULL,
  packetKey  TEXT NOT NULL,
  payload    TEXT NOT NULL,
  acceptedAt INTEGER NOT NULL,
  PRIMARY KEY (channel, seq)
);
CREATE TABLE IF NOT EXISTS packets (
  packetKey   TEXT PRIMARY KEY,
  channel     TEXT NOT NULL,
  firstSeq    INTEGER NOT NULL,
  lastSeq     INTEGER NOT NULL,
  seqs        TEXT NOT NULL,
  specVersion INTEGER NOT NULL,
  state       TEXT NOT NULL,            -- accepted | buffered
  receivedAt  INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS buffered_records (
  packetKey TEXT NOT NULL,
  channel   TEXT NOT NULL,
  seq       INTEGER NOT NULL,
  payload   TEXT NOT NULL,
  PRIMARY KEY (packetKey, seq)
);
CREATE TABLE IF NOT EXISTS channel_state (
  channel   TEXT PRIMARY KEY,
  watermark INTEGER NOT NULL            -- 已连续收下的最大 seq
);
-- 按通道迁移围栏：某通道完成交接后，旧端对该通道的一切整包投递一律拒绝（迟到包不得入账）
CREATE TABLE IF NOT EXISTS channel_fences (
  channel          TEXT PRIMARY KEY,
  migration_key    TEXT NOT NULL,
  state            TEXT NOT NULL,       -- fenced
  source_watermark INTEGER NOT NULL DEFAULT 0,
  accepted_count   INTEGER NOT NULL DEFAULT 0,
  packet_count     INTEGER NOT NULL DEFAULT 0,
  fenced_at        INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_packets_pending ON packets(channel, firstSeq) WHERE state='buffered';
CREATE INDEX IF NOT EXISTS idx_packets_accepted_keyset
  ON packets(channel, state, firstSeq, packetKey);
`;

/** 通道已在旧端围栏：/packets 必须以 409 拒绝，且绝不写库 */
export class FencedChannelError extends Error {
  constructor(
    public migrationKey: string,
    public watermark: number,
    message: string,
  ) {
    super(message);
    this.name = 'FencedChannelError';
  }
}

/** 迁移复制用的完整原包（元数据保持原 packetKey/规格版本/边界，records 为该键在 accepted 中的负载归属） */
export interface ExportPacket {
  packetKey: string;
  channel: string;
  specVersion: number;
  firstSeq: number;
  lastSeq: number;
  seqs: number[];
  records: { seq: number; payload: string }[];
}

export interface Manifest {
  channel: string;
  watermark: number;
  acceptedCount: number;
  fenced: boolean;
  migrationKey: string | null;
  packets: {
    packetKey: string; specVersion: number; firstSeq: number; lastSeq: number;
    seqs: number[]; state: string;
  }[];
  records: { seq: number; payload: string; packetKey: string }[];
}

export interface InboundPacket {
  packetKey: string;
  channel: string;
  specVersion: number;
  firstSeq: number;
  lastSeq: number;
  seqs: number[];
  records: { seq: number; payload: string }[];
}

export class ReceiverStore {
  db: DatabaseSync = openDb('receiver', SCHEMA);
  private pSelectPacket = this.db.prepare('SELECT packetKey FROM packets WHERE packetKey=?');
  private pInsertPacket = this.db.prepare(
    'INSERT OR IGNORE INTO packets VALUES (?,?,?,?,?,?,?,?)',
  );
  private pInsertAccepted = this.db.prepare(
    'INSERT OR IGNORE INTO accepted VALUES (?,?,?,?,?)',
  );
  private pGetState = this.db.prepare('SELECT watermark FROM channel_state WHERE channel=?');
  private pUpsertState = this.db.prepare(
    `INSERT INTO channel_state(channel, watermark) VALUES(?,?)
     ON CONFLICT(channel) DO UPDATE SET watermark=excluded.watermark`,
  );
  private pNextBuffered = this.db.prepare(
    "SELECT * FROM packets WHERE channel=? AND state='buffered' ORDER BY firstSeq LIMIT 1",
  );
  private pMarkAccepted = this.db.prepare("UPDATE packets SET state='accepted' WHERE packetKey=?");
  private pInsBuffered = this.db.prepare(
    'INSERT OR IGNORE INTO buffered_records VALUES(?,?,?,?)',
  );
  private pBufferedRecs = this.db.prepare(
    'SELECT seq, payload FROM buffered_records WHERE packetKey=? ORDER BY seq',
  );
  private pDelBuffered = this.db.prepare('DELETE FROM buffered_records WHERE packetKey=?');
  private pGetFence = this.db.prepare('SELECT * FROM channel_fences WHERE channel=?');
  private pUpsertFence = this.db.prepare(
    `INSERT INTO channel_fences(channel, migration_key, state, source_watermark, accepted_count, packet_count, fenced_at)
     VALUES(?,?, 'fenced', ?,?,?,?)
     ON CONFLICT(channel) DO UPDATE SET migration_key=excluded.migration_key, state='fenced',
       source_watermark=excluded.source_watermark, accepted_count=excluded.accepted_count,
       packet_count=excluded.packet_count, fenced_at=excluded.fenced_at`,
  );
  private pAcceptedCount = this.db.prepare('SELECT COUNT(*) c FROM accepted WHERE channel=?');
  private pAcceptedPackets = this.db.prepare(
    "SELECT COUNT(*) c FROM packets WHERE channel=? AND state='accepted'",
  );
  private pExportPage = this.db.prepare(
    `SELECT packetKey, channel, specVersion, firstSeq, lastSeq, seqs FROM packets
     WHERE channel=? AND state='accepted'
       AND (firstSeq > ? OR (firstSeq = ? AND packetKey > ?))
     ORDER BY firstSeq, packetKey LIMIT ?`,
  );
  private pRecsByKey = this.db.prepare(
    'SELECT seq, payload FROM accepted WHERE channel=? AND packetKey=? ORDER BY seq',
  );
  private pAllAccepted = this.db.prepare(
    'SELECT seq, payload, packetKey FROM accepted WHERE channel=? ORDER BY seq',
  );
  private pAllPacketMeta = this.db.prepare(
    'SELECT packetKey, specVersion, firstSeq, lastSeq, seqs, state FROM packets WHERE channel=? ORDER BY firstSeq, packetKey',
  );
  private pMaxContiguous = this.db.prepare(
    'SELECT seq FROM accepted WHERE channel=? ORDER BY seq',
  );

  constructor() {
    // db 已在字段声明处初始化
  }

  /**
   * 整包收下，保证每个通道不丢、不重、顺序与输入一致：
   * 1. 包已见过（重试/重复投递/重组后与已收区间重叠）→ 幂等成功，绝不重复收下
   * 2. 包首 seq 恰为水位+1 → 立即整包收下，并连带收下所有已缓冲的接续包
   * 3. 包落在水位之后（乱序到达）→ 落库缓冲，等前序补齐后按序连收
   */
  ingest(p: InboundPacket): {
    duplicate: boolean;
    newlyAccepted: number;
    watermark: number;
    /** 该包（按 packetKey）是否已被接收端完整收下；发送端只据此确认单个包 */
    packetAccepted: boolean;
  } {
    validate(p);
    const now = Date.now();
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const result = this.doIngest(p, now);
      this.db.exec('COMMIT');
      return result;
    } catch (e) {
      this.db.exec('ROLLBACK');
      throw e;
    }
  }

  private doIngest(p: InboundPacket, now: number) {
    // 迁移围栏优先于一切裁决：交接后迟到/重试包在旧端一律拒绝，绝不入账
    const fence = this.pGetFence.get(p.channel) as
      | { migration_key: string; source_watermark: number } | undefined;
    if (fence) {
      throw new FencedChannelError(
        fence.migration_key,
        fence.source_watermark,
        `通道 ${p.channel} 已迁移（migration=${fence.migration_key}），旧端已围栏，拒绝整包 ${p.packetKey}`,
      );
    }
    const seen = this.pSelectPacket.get(p.packetKey);
    const wm = this.watermark(p.channel);

    if (seen) {
      // 重试或重复投递：实时读取该包当前状态。
      // 它可能在首次缓冲后，已被后续包触发的 drain() 连收为 accepted，
      // 不能用首次处理时的缓存状态，否则已收下的包会被误报为未确认。
      const live = this.db
        .prepare('SELECT state FROM packets WHERE packetKey=?')
        .get(p.packetKey) as { state: string } | undefined;
      const accepted = live?.state === 'accepted';
      return {
        duplicate: true,
        newlyAccepted: 0,
        watermark: this.watermark(p.channel),
        packetAccepted: accepted,
      };
    }

    if (p.firstSeq <= wm) {
      // 规格切换后旧包被重组，新包可能与接收端已收下、而发送方尚未拿到 ACK 的区间重叠。
      // 包是原子投递的，重叠时只合并水位之后的缺失尾段（INSERT OR IGNORE 兜底防重），
      // 首 seq 已在水位内 ⇒ 尾段与水位连续，可直接推进并继续连收缓冲包。
      this.pInsertPacket.run(
        p.packetKey, p.channel, p.firstSeq, p.lastSeq, JSON.stringify(p.seqs),
        p.specVersion, 'accepted', now,
      );
      let n = 0;
      for (const r of p.records) {
        if (r.seq <= wm) continue;
        const info = this.pInsertAccepted.run(p.channel, r.seq, p.packetKey, r.payload, now);
        n += Number(info.changes ?? 0);
      }
      if (p.lastSeq > wm) this.pUpsertState.run(p.channel, p.lastSeq);
      const drained = this.drain(p.channel, now);
      return { duplicate: n === 0, newlyAccepted: n + drained, watermark: this.watermark(p.channel), packetAccepted: true };
    }

    if (p.firstSeq === wm + 1) {
      const n1 = this.acceptNow(p, now);
      const drained = this.drain(p.channel, now);
      return { duplicate: false, newlyAccepted: n1 + drained, watermark: this.watermark(p.channel), packetAccepted: true };
    }

    // firstSeq > wm+1：前序包还在路上，先整包缓冲（payload 一并落盘）
    this.pInsertPacket.run(
      p.packetKey, p.channel, p.firstSeq, p.lastSeq, JSON.stringify(p.seqs),
      p.specVersion, 'buffered', now,
    );
    for (const r of p.records) this.pInsBuffered.run(p.packetKey, p.channel, r.seq, r.payload);
    return { duplicate: false, newlyAccepted: 0, watermark: wm, packetAccepted: false };
  }

  private watermark(channel: string): number {
    return (this.pGetState.get(channel) as { watermark: number } | undefined)?.watermark ?? 0;
  }

  private acceptNow(p: InboundPacket, now: number): number {
    this.pInsertPacket.run(
      p.packetKey, p.channel, p.firstSeq, p.lastSeq, JSON.stringify(p.seqs),
      p.specVersion, 'accepted', now,
    );
    for (const r of p.records) {
      this.pInsertAccepted.run(p.channel, r.seq, p.packetKey, r.payload, now);
    }
    this.pUpsertState.run(p.channel, p.lastSeq);
    return p.records.length;
  }

  /**
   * 水位推进后，把首 seq 恰好接续水位的缓冲包依次连收。
   * 循环次数只与本次连收的包数有关，与已收历史总量、缓冲积压总量都无关：
   * 每次只取 firstSeq 最小的一个缓冲包，不接续就立刻停止。
   */
  private drain(channel: string, now: number): number {
    let accepted = 0;
    for (;;) {
      const wm = this.watermark(channel);
      const next = this.pNextBuffered.get(channel) as
        | { packetKey: string; firstSeq: number; lastSeq: number } | undefined;
      if (!next || next.firstSeq !== wm + 1) break;
      const recs = this.pBufferedRecs.all(next.packetKey) as { seq: number; payload: string }[];
      for (const r of recs) this.pInsertAccepted.run(channel, r.seq, next.packetKey, r.payload, now);
      this.pMarkAccepted.run(next.packetKey);
      this.pDelBuffered.run(next.packetKey);
      this.pUpsertState.run(channel, next.lastSeq);
      accepted += recs.length;
    }
    return accepted;
  }

  stats() {
    const channels = this.db
      .prepare(
        `SELECT cs.channel, cs.watermark,
                (SELECT COUNT(*) FROM accepted a WHERE a.channel=cs.channel) AS accepted,
                (SELECT COUNT(*) FROM packets p WHERE p.channel=cs.channel AND p.state='buffered') AS bp
         FROM channel_state cs ORDER BY cs.channel`,
      )
      .all() as { channel: string; watermark: number; accepted: number; bp: number }[];
    const totalAccepted = (this.db.prepare('SELECT COUNT(*) c FROM accepted').get() as { c: number }).c;
    return {
      channels: channels.map((c) => ({
        channel: c.channel,
        watermark: c.watermark,
        accepted: c.accepted,
        bufferedPackets: c.bp,
      })),
      totalAccepted,
    };
  }

  /** 验证/排查用：接收端见过的包 */
  listPackets(channel?: string) {
    const sql = channel
      ? 'SELECT packetKey, channel, firstSeq, lastSeq, specVersion, state FROM packets WHERE channel=? ORDER BY firstSeq, packetKey'
      : 'SELECT packetKey, channel, firstSeq, lastSeq, specVersion, state FROM packets ORDER BY channel, firstSeq';
    const stmt = this.db.prepare(sql);
    return (channel ? stmt.all(channel) : stmt.all()) as {
      packetKey: string; channel: string; firstSeq: number; lastSeq: number; specVersion: number; state: string;
    }[];
  }

  /** 验证/排查用：按通道导出实际收下的记录（顺序与输入一致） */
  dump(channel?: string, limit = 500) {
    const out: Record<string, { seq: number; payload: string; packetKey: string }[]> = {};
    const rows = (channel
      ? this.db
          .prepare('SELECT channel, seq, payload, packetKey FROM accepted WHERE channel=? ORDER BY channel, seq LIMIT ?')
          .all(channel, limit)
      : this.db
          .prepare('SELECT channel, seq, payload, packetKey FROM accepted ORDER BY channel, seq LIMIT ?')
          .all(limit)) as { channel: string; seq: number; payload: string; packetKey: string }[];
    for (const r of rows) (out[r.channel] ??= []).push({ seq: r.seq, payload: r.payload, packetKey: r.packetKey });
    return out;
  }

  // ===================== 按通道迁移：旧端围栏 / 历史导出 / 新端快照导入 / 核对清单 =====================

  /**
   * 旧端围栏：持久化后，该通道的 /packets 全部拒绝（含未知新包与旧包重试）。
   * 围栏与水位/计数在同一事务内读出，返回交接时刻的权威边界。幂等（重复围栏返回现状）。
   */
  fenceChannel(channel: string, migrationKey: string): {
    fenced: true; changed: boolean; migrationKey: string; watermark: number; accepted: number; packets: number;
  } {
    const now = Date.now();
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const existed = this.pGetFence.get(channel) as { migration_key: string } | undefined;
      const wm = this.watermark(channel);
      const accepted = Number((this.pAcceptedCount.get(channel) as { c: number }).c);
      const packets = Number((this.pAcceptedPackets.get(channel) as { c: number }).c);
      this.pUpsertFence.run(channel, migrationKey, wm, accepted, packets, now);
      this.db.exec('COMMIT');
      return {
        fenced: true,
        changed: !existed || existed.migration_key !== migrationKey,
        migrationKey, watermark: wm, accepted, packets,
      };
    } catch (e) {
      this.db.exec('ROLLBACK');
      throw e;
    }
  }

  migrationStatus(channel: string) {
    const fence = this.pGetFence.get(channel) as
      | { channel: string; migration_key: string; state: string; source_watermark: number;
          accepted_count: number; packet_count: number; fenced_at: number } | undefined;
    return {
      channel,
      watermark: this.watermark(channel),
      fenced: fence?.state === 'fenced',
      migrationKey: fence?.migration_key ?? null,
      fence: fence ?? null,
    };
  }

  /**
   * 键集分页导出“已完整收下”的原包历史（state='accepted'），保持原 packetKey/规格版本/序号边界。
   * 游标按 (firstSeq, packetKey)，调用方从上一页最后一行回传；复制期间旧端可继续收包。
   */
  exportChannel(
    channel: string,
    cursor: { firstSeq: number; packetKey: string } | null,
    limit = 100,
  ): { channel: string; nextCursor: { firstSeq: number; packetKey: string } | null; packets: ExportPacket[] } {
    const pageSize = Math.min(500, Math.max(1, Math.floor(limit) || 100));
    const cf = cursor?.firstSeq ?? 0;
    const ck = cursor?.packetKey ?? '';
    const rows = this.pExportPage.all(channel, cf, cf, ck, pageSize) as
      { packetKey: string; channel: string; specVersion: number; firstSeq: number; lastSeq: number; seqs: string }[];
    const packets: ExportPacket[] = rows.map((r) => ({
      packetKey: r.packetKey,
      channel: r.channel,
      specVersion: r.specVersion,
      firstSeq: r.firstSeq,
      lastSeq: r.lastSeq,
      seqs: JSON.parse(r.seqs) as number[],
      records: this.pRecsByKey.all(channel, r.packetKey) as { seq: number; payload: string }[],
    }));
    const last = rows.at(-1);
    return {
      channel,
      packets,
      nextCursor: last ? { firstSeq: last.firstSeq, packetKey: last.packetKey } : null,
    };
  }

  /**
   * 新端快照导入：按原包键幂等落库（INSERT OR IGNORE），记录负载归属保持原 packetKey。
   * 单事务一页；重复推送/进程重启后重放整页都不会产生重复或错位。导入后重算连续水位。
   */
  importSnapshot(
    migrationKey: string,
    channel: string,
    packets: ExportPacket[],
  ): { migrationKey: string; channel: string; packets: number; recordsImported: number; watermark: number } {
    if (!Array.isArray(packets)) throw new Error('packets must be an array');
    const now = Date.now();
    this.db.exec('BEGIN IMMEDIATE');
    try {
      let recordsImported = 0;
      for (const p of packets) {
        if (!p.packetKey || !p.channel || !Array.isArray(p.seqs) || !Array.isArray(p.records)) {
          throw new Error('malformed export packet');
        }
        this.pInsertPacket.run(
          p.packetKey, p.channel, p.firstSeq, p.lastSeq, JSON.stringify(p.seqs),
          p.specVersion, 'accepted', now,
        );
        for (const r of p.records) {
          const info = this.pInsertAccepted.run(p.channel, r.seq, p.packetKey, r.payload, now);
          recordsImported += Number(info.changes ?? 0);
        }
      }
      const wm = this.recomputeWatermark(channel);
      this.db.exec('COMMIT');
      return { migrationKey, channel, packets: packets.length, recordsImported, watermark: wm };
    } catch (e) {
      this.db.exec('ROLLBACK');
      throw e;
    }
  }

  /** 以 accepted 表为准重算通道连续水位（最长 1..wm 前缀），只增不减 */
  private recomputeWatermark(channel: string): number {
    const rows = this.pMaxContiguous.all(channel) as { seq: number }[];
    let wm = 0;
    for (const r of rows) {
      if (r.seq === wm + 1) wm = r.seq;
      else if (r.seq > wm + 1) break;
    }
    const cur = this.watermark(channel);
    const next = Math.max(cur, wm);
    if (next !== cur) this.pUpsertState.run(channel, next);
    return next;
  }

  /** 迁移核对清单：权威记录 + 原包元数据 + 围栏状态，供迁移管理器逐项比对 */
  manifest(channel: string): Manifest {
    const records = this.pAllAccepted.all(channel) as Manifest['records'];
    const packets = (this.pAllPacketMeta.all(channel) as
      { packetKey: string; specVersion: number; firstSeq: number; lastSeq: number; seqs: string; state: string }[])
      .map((p) => ({ ...p, seqs: JSON.parse(p.seqs) as number[] }));
    const st = this.migrationStatus(channel);
    return {
      channel,
      watermark: st.watermark,
      acceptedCount: records.length,
      fenced: st.fenced,
      migrationKey: st.migrationKey,
      packets,
      records,
    };
  }
}

function validate(p: InboundPacket): void {
  if (!p.packetKey || !p.channel) throw new Error('packetKey/channel required');
  if (!Array.isArray(p.seqs) || p.seqs.length === 0) throw new Error('empty packet');
  if (p.seqs.length !== p.records.length) throw new Error('seqs/records length mismatch');
  for (let i = 0; i < p.seqs.length; i++) {
    if (p.records[i].seq !== p.seqs[i]) throw new Error('records order mismatch');
    if (i > 0 && p.seqs[i] !== p.seqs[i - 1] + 1) throw new Error('seqs not contiguous');
  }
  if (p.firstSeq !== p.seqs[0] || p.lastSeq !== p.seqs[p.seqs.length - 1]) {
    throw new Error('firstSeq/lastSeq mismatch');
  }
}
