import { DatabaseSync } from 'node:sqlite';
import { openDb } from '../common/config.ts';

/**
 * 同一台机器上可并排拉起多个本地接收实例做扩容/迁移验证：
 * RECEIVER_INSTANCE_NAME 决定独立的数据子目录与 sqlite 文件名（默认 receiver，与既有部署兼容）。
 */
export function receiverInstanceName(): string {
  return process.env.RECEIVER_INSTANCE_NAME?.trim() || 'receiver';
}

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
-- 通道级迁移权属：每个接收实例对某通道只保留最新一条权属记录。
-- state=fenced-out 表示本实例已把该通道在线迁出，此后迟到的旧请求一律不得入账；
-- state=seeded-target 表示本实例是迁移目标，已按源端实收边界播种水位。
CREATE TABLE IF NOT EXISTS channel_ownership (
  channel      TEXT PRIMARY KEY,
  state        TEXT NOT NULL,           -- fenced-out | seeded-target
  migration_id TEXT,
  epoch        INTEGER NOT NULL DEFAULT 0,
  cut_seq      INTEGER NOT NULL DEFAULT 0,
  peer_id      TEXT,
  peer_port    INTEGER,
  updated_at   INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_packets_pending ON packets(channel, firstSeq) WHERE state='buffered';
`;

/** 通道已从本接收实例迁出：/packets 必须以 409 CHANNEL_MIGRATED 拒绝迟到旧请求 */
export class MigrationFencedError extends Error {
  readonly code = 'CHANNEL_MIGRATED';
  constructor(
    readonly channel: string,
    readonly migrationId: string,
    readonly cutSeq: number,
    readonly targetPort: number | null,
  ) {
    super(
      `channel ${channel} migrated away from this receiver (migration=${migrationId || '?'}, ` +
        `sourceLastAcceptedSeq=${cutSeq}${targetPort ? `, targetPort=${targetPort}` : ''}); ` +
        'late/old packet requests are fenced and must not be booked here',
    );
    this.name = 'MigrationFencedError';
  }
}

export interface FenceReport {
  migrationId: string;
  epoch: number;
  channel: string;
  /** 源端最后“连续实收”的 seq（水位）；新端从 cutSeq+1 开始 */
  cutSeq: number;
  watermark: number;
  acceptedCount: number;
  acceptedRange: { first: number | null; last: number | null };
  /** 已整包落盘但因前序缺口仍缓冲的包（原端保留的已收整包留痕） */
  buffered: { packetKey: string; firstSeq: number; lastSeq: number }[];
  reused: boolean;
}

export interface SeedReport {
  migrationId: string;
  epoch: number;
  channel: string;
  cutSeq: number;
  watermark: number;
  previousWatermark: number;
  reused: boolean;
}

interface OwnershipRow {
  channel: string;
  state: string;
  migration_id: string | null;
  epoch: number;
  cut_seq: number;
  peer_id: string | null;
  peer_port: number | null;
  updated_at: number;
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

export interface FenceInput {
  migrationId: string;
  epoch: number;
  channel: string;
  targetId?: string;
  targetPort?: number;
}

export interface SeedInput {
  migrationId: string;
  epoch: number;
  channel: string;
  cutSeq: number;
  sourceId?: string;
  sourcePort?: number;
}

export class ReceiverStore {
  db: DatabaseSync = openDb(receiverInstanceName(), SCHEMA);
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
  private pGetOwnership = this.db.prepare('SELECT * FROM channel_ownership WHERE channel=?');
  private pListOwnership = this.db.prepare('SELECT * FROM channel_ownership ORDER BY channel');
  private pUpsertOwnership = this.db.prepare(
    `INSERT INTO channel_ownership(channel, state, migration_id, epoch, cut_seq, peer_id, peer_port, updated_at)
     VALUES(?,?,?,?,?,?,?,?)
     ON CONFLICT(channel) DO UPDATE SET state=excluded.state, migration_id=excluded.migration_id,
       epoch=excluded.epoch, cut_seq=excluded.cut_seq, peer_id=excluded.peer_id,
       peer_port=excluded.peer_port, updated_at=excluded.updated_at`,
  );
  private pAcceptedRange = this.db.prepare(
    'SELECT COUNT(*) c, MIN(seq) firstSeq, MAX(seq) lastSeq FROM accepted WHERE channel=?',
  );
  private pBufferedList = this.db.prepare(
    "SELECT packetKey, firstSeq, lastSeq FROM packets WHERE channel=? AND state='buffered' ORDER BY firstSeq",
  );

  constructor() {
    // db 已在字段声明处初始化
  }

  /** 通道当前权属；无记录即本实例本地承接（默认路由） */
  ownership(channel: string): OwnershipRow | undefined {
    return this.pGetOwnership.get(channel) as unknown as OwnershipRow | undefined;
  }

  listOwnerships(): OwnershipRow[] {
    return this.pListOwnership.all() as unknown as OwnershipRow[];
  }

  /**
   * 源端交接栅栏（原子、幂等、可随进程重启恢复）：
   * 在一个事务里把通道置为 fenced-out 并拍下当前连续实收水位 cutSeq。
   * 此后任何 /packets 请求都会在入账前被拒绝；同一 migrationId 重复调用返回同一边界。
   * 边界只取接收端自己的连续水位，不依赖转发端 ACK 水位——确认被扣住也能交接。
   */
  fenceSource(input: FenceInput): FenceReport {
    const now = Date.now();
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const existing = this.ownership(input.channel);
      if (existing && existing.migration_id === input.migrationId && existing.state === 'fenced-out') {
        this.db.exec('COMMIT');
        return this.buildFenceReport(input, existing.cut_seq, true);
      }
      const cutSeq = this.watermark(input.channel);
      this.pUpsertOwnership.run(
        input.channel, 'fenced-out', input.migrationId, input.epoch, cutSeq,
        input.targetId ?? null, input.targetPort ?? null, now,
      );
      this.db.exec('COMMIT');
      return this.buildFenceReport(input, cutSeq, false);
    } catch (e) {
      this.db.exec('ROLLBACK');
      throw e;
    }
  }

  /**
   * 目标端播种：把通道水位初始化为源端最后实收边界 cutSeq（单调不减，重启/重复调用安全）。
   * 之后到达的、与已收区间重叠的旧包按既有重叠合并规则只补缺失尾段，绝不重复入账。
   */
  seedTarget(input: SeedInput): SeedReport {
    const now = Date.now();
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const previousWatermark = this.watermark(input.channel);
      const watermark = Math.max(previousWatermark, input.cutSeq);
      if (watermark > previousWatermark) this.pUpsertState.run(input.channel, watermark);
      const existing = this.ownership(input.channel);
      const reused = existing?.migration_id === input.migrationId && existing.state === 'seeded-target';
      this.pUpsertOwnership.run(
        input.channel, 'seeded-target', input.migrationId, input.epoch, watermark,
        input.sourceId ?? null, input.sourcePort ?? null, now,
      );
      this.db.exec('COMMIT');
      return {
        migrationId: input.migrationId, epoch: input.epoch, channel: input.channel,
        cutSeq: input.cutSeq, watermark, previousWatermark, reused,
      };
    } catch (e) {
      this.db.exec('ROLLBACK');
      throw e;
    }
  }

  /** 查询某通道在本实例的权威实收边界（迁移编排用，不改变任何状态） */
  boundary(channel: string): {
    channel: string;
    watermark: number;
    acceptedCount: number;
    acceptedRange: { first: number | null; last: number | null };
    buffered: { packetKey: string; firstSeq: number; lastSeq: number }[];
    ownership: OwnershipRow | undefined;
  } {
    const range = this.pAcceptedRange.get(channel) as { c: number; firstSeq: number | null; lastSeq: number | null };
    const buffered = this.pBufferedList.all(channel) as { packetKey: string; firstSeq: number; lastSeq: number }[];
    return {
      channel,
      watermark: this.watermark(channel),
      acceptedCount: range.c,
      acceptedRange: { first: range.firstSeq, last: range.lastSeq },
      buffered,
      ownership: this.ownership(channel),
    };
  }

  private buildFenceReport(input: FenceInput, cutSeq: number, reused: boolean): FenceReport {
    const range = this.pAcceptedRange.get(input.channel) as { c: number; firstSeq: number | null; lastSeq: number | null };
    const buffered = this.pBufferedList.all(input.channel) as { packetKey: string; firstSeq: number; lastSeq: number }[];
    return {
      migrationId: input.migrationId,
      epoch: input.epoch,
      channel: input.channel,
      cutSeq,
      watermark: this.watermark(input.channel),
      acceptedCount: range.c,
      acceptedRange: { first: range.firstSeq, last: range.lastSeq },
      buffered,
      reused,
    };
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
    // 迁移栅栏优先于一切入账逻辑：本实例已把该通道交出后，迟到的旧请求（含旧包重试、
    // 切换前在途请求的延迟到达）一律拒绝，绝不写入 accepted/packets/buffered。
    const own = this.ownership(p.channel);
    if (own && own.state === 'fenced-out') {
      throw new MigrationFencedError(p.channel, own.migration_id ?? '', own.cut_seq, own.peer_port);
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
    const ownership = new Map(this.listOwnerships().map((o) => [o.channel, o]));
    const totalAccepted = (this.db.prepare('SELECT COUNT(*) c FROM accepted').get() as { c: number }).c;
    return {
      instance: receiverInstanceName(),
      channels: channels.map((c) => {
        const o = ownership.get(c.channel);
        return {
          channel: c.channel,
          watermark: c.watermark,
          accepted: c.accepted,
          bufferedPackets: c.bp,
          ownership: o ? {
            state: o.state,
            migrationId: o.migration_id,
            epoch: o.epoch,
            cutSeq: o.cut_seq,
            peerId: o.peer_id,
            peerPort: o.peer_port,
          } : { state: 'local' },
        };
      }),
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
