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
CREATE INDEX IF NOT EXISTS idx_packets_pending ON packets(channel, firstSeq) WHERE state='buffered';
`;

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
