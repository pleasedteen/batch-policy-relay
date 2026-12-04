import { createHash } from 'node:crypto';
import type { DatabaseSync } from 'node:sqlite';
import { config, log } from '../common/config.ts';
import { httpCall } from '../common/http.ts';
import type { ForwarderStore } from './store.ts';

const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

/**
 * 按通道迁移接收端的持久化状态机（运行在转发端进程内，与 SenderLoop 一样无内存关键态）：
 *
 *   copying      键集分页复制旧端已收原包历史到新端（旧端照常收包，复制可多轮、可整页重放）
 *   fencing      调旧端 /migrate/fence 持久化围栏（之后旧端拒绝该通道一切 /packets）
 *   final_copy   旧端冻结后再做一轮完整复制（补齐围栏前后的尾差，幂等）
 *   switching    单事务：通道路由切到新端 + 该通道在途包全部 superseded（工作量只随在途窗口）
 *   verifying    尾部强制组包、按当前规格续投收敛，然后逐项核对原包键/边界/规格版本/负载归属
 *   done|failed
 *
 * 所有阶段都在 SQLite 里；进程重启后 start() 立即从最早的未完成行继续，HTTP 步骤全部幂等。
 */

export type MigrationPhase =
  | 'copying'
  | 'fencing'
  | 'final_copy'
  | 'switching'
  | 'verifying'
  | 'done'
  | 'failed';

const ACTIVE_PHASES: MigrationPhase[] = ['copying', 'fencing', 'final_copy', 'switching', 'verifying'];
const COPY_PAGE_LIMIT = 100;
const MAX_PAGES = 10000;

export interface MigrationRow {
  id: number;
  migrationKey: string;
  channel: string;
  sourceHost: string;
  sourcePort: number;
  targetHost: string;
  targetPort: number;
  phase: MigrationPhase;
  copyPackets: number;
  copyRecords: number;
  copyWatermark: number;
  sourceWatermark: number | null;
  sourceAccepted: number | null;
  sourcePackets: number | null;
  cutoverSuperseded: number;
  verified: boolean;
  verifyDetail: VerifyDetail | null;
  error: string | null;
  createdAt: number;
  updatedAt: number;
  finishedAt: number | null;
}

interface ExportResp {
  channel: string;
  nextCursor: { firstSeq: number; packetKey: string } | null;
  packets: {
    packetKey: string; channel: string; specVersion: number; firstSeq: number; lastSeq: number;
    seqs: number[]; records: { seq: number; payload: string }[];
  }[];
}

interface FenceResp {
  fenced: boolean;
  changed: boolean;
  migrationKey: string;
  watermark: number;
  accepted: number;
  packets: number;
}

interface ManifestResp {
  channel: string;
  watermark: number;
  acceptedCount: number;
  fenced: boolean;
  migrationKey: string | null;
  packets: { packetKey: string; specVersion: number; firstSeq: number; lastSeq: number; seqs: number[]; state: string }[];
  records: { seq: number; payload: string; packetKey: string }[];
}

export interface VerifyDetail {
  checkedAt: number;
  migrationKey: string;
  checks: Record<string, boolean>;
  failedChecks: string[];
  allPassed: boolean;
  source: { watermark: number; acceptedCount: number; packetCount: number; specVersions: number[]; digest: string };
  target: { watermark: number; acceptedCount: number; packetCount: number; specVersions: number[]; digest: string };
  currentSpecVersion: number;
}

function mapRow(r: Record<string, any>): MigrationRow {
  return {
    id: r.id,
    migrationKey: r.migration_key,
    channel: r.channel,
    sourceHost: r.source_host,
    sourcePort: r.source_port,
    targetHost: r.target_host,
    targetPort: r.target_port,
    phase: r.phase as MigrationPhase,
    copyPackets: r.copy_packets,
    copyRecords: r.copy_records,
    copyWatermark: r.copy_watermark,
    sourceWatermark: r.source_watermark,
    sourceAccepted: r.source_accepted,
    sourcePackets: r.source_packets,
    cutoverSuperseded: r.cutover_superseded,
    verified: r.verified === 1,
    verifyDetail: r.verify_detail ? (JSON.parse(r.verify_detail) as VerifyDetail) : null,
    error: r.error,
    createdAt: r.created_at,
    updatedAt: r.updated_at,
    finishedAt: r.finished_at,
  };
}

export interface CreateMigrationInput {
  channel: string;
  source: { host: string; port: number };
  target: { host: string; port: number };
}

export class MigrationStore {
  constructor(private db: DatabaseSync) {}

  create(input: CreateMigrationInput): MigrationRow {
    const now = Date.now();
    const key = `mig-${input.channel}-${now.toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
    const active = this.db
      .prepare(
        `SELECT migration_key, phase FROM migrations
         WHERE channel=? AND phase IN ('copying','fencing','final_copy','switching','verifying')
         ORDER BY id DESC LIMIT 1`,
      )
      .get(input.channel) as { migration_key: string; phase: string } | undefined;
    if (active) {
      throw new Error(`通道 ${input.channel} 已有进行中的迁移 ${active.migration_key}（phase=${active.phase}）`);
    }
    const info = this.db
      .prepare(
        `INSERT INTO migrations(migration_key, channel, source_host, source_port, target_host, target_port,
                                phase, created_at, updated_at)
         VALUES(?,?,?,?,?,?, 'copying', ?, ?)`,
      )
      .run(
        key, input.channel, input.source.host, input.source.port, input.target.host, input.target.port, now, now,
      );
    return this.getById(Number(info.lastInsertRowid))!;
  }

  getById(id: number): MigrationRow | undefined {
    const r = this.db.prepare('SELECT * FROM migrations WHERE id=?').get(id) as Record<string, any> | undefined;
    return r ? mapRow(r) : undefined;
  }

  getByKey(key: string): MigrationRow | undefined {
    const r = this.db.prepare('SELECT * FROM migrations WHERE migration_key=?').get(key) as
      | Record<string, any> | undefined;
    return r ? mapRow(r) : undefined;
  }

  list(channel?: string): MigrationRow[] {
    const rows = (channel
      ? this.db.prepare('SELECT * FROM migrations WHERE channel=? ORDER BY id').all(channel)
      : this.db.prepare('SELECT * FROM migrations ORDER BY id').all()) as Record<string, any>[];
    return rows.map(mapRow);
  }

  active(): MigrationRow[] {
    const placeholders = ACTIVE_PHASES.map(() => '?').join(',');
    const rows = this.db
      .prepare(`SELECT * FROM migrations WHERE phase IN (${placeholders}) ORDER BY id`)
      .all(...ACTIVE_PHASES) as Record<string, any>[];
    return rows.map(mapRow);
  }

  setPhase(id: number, phase: MigrationPhase, patch: {
    copyPackets?: number; copyRecords?: number; copyWatermark?: number; error?: string | null;
  } = {}): void {
    this.db
      .prepare(
        `UPDATE migrations SET phase=?, copy_packets=COALESCE(?, copy_packets),
           copy_records=COALESCE(?, copy_records), copy_watermark=COALESCE(?, copy_watermark),
           error=?, updated_at=? WHERE id=?`,
      )
      .run(
        phase,
        patch.copyPackets ?? null,
        patch.copyRecords ?? null,
        patch.copyWatermark ?? null,
        patch.error === undefined ? null : patch.error,
        Date.now(),
        id,
      );
  }

  recordCopyProgress(id: number, packets: number, records: number, watermark: number): void {
    this.db
      .prepare('UPDATE migrations SET copy_packets=?, copy_records=?, copy_watermark=?, updated_at=? WHERE id=?')
      .run(packets, records, watermark, Date.now(), id);
  }

  saveFenceResult(id: number, f: FenceResp): void {
    this.db
      .prepare(
        `UPDATE migrations SET source_watermark=?, source_accepted=?, source_packets=?, updated_at=? WHERE id=?`,
      )
      .run(f.watermark, f.accepted, f.packets, Date.now(), id);
  }

  recordError(id: number, error: string): void {
    this.db.prepare('UPDATE migrations SET error=?, updated_at=? WHERE id=?').run(error, Date.now(), id);
  }

  /**
   * 交接原子事务：路由切换 + 该通道在途旧包全部 superseded + 迁移进入 verifying。
   * 停投工作量 = 一次索引 UPDATE，行数只随该通道在途窗口（MAX_INFLIGHT）变化，与历史/积压无关。
   */
  cutover(m: MigrationRow, now: number): number {
    this.db.exec('BEGIN IMMEDIATE');
    try {
      this.db
        .prepare(
          `INSERT INTO channel_routes(channel, host, port, epoch, updated_at) VALUES(?,?,?,1,?)
           ON CONFLICT(channel) DO UPDATE SET host=excluded.host, port=excluded.port,
             epoch=channel_routes.epoch+1, updated_at=excluded.updated_at`,
        )
        .run(m.channel, m.targetHost, m.targetPort, now);
      const info = this.db
        .prepare("UPDATE packets SET state='superseded', updated_at=? WHERE channel=? AND state='inflight'")
        .run(now, m.channel);
      const superseded = Number(info.changes ?? 0);
      this.db
        .prepare(
          `UPDATE migrations SET phase='verifying', cutover_superseded=?, error=NULL, updated_at=? WHERE id=?`,
        )
        .run(superseded, now, m.id);
      this.db.exec('COMMIT');
      return superseded;
    } catch (e) {
      this.db.exec('ROLLBACK');
      throw e;
    }
  }

  complete(id: number, detail: VerifyDetail): void {
    const now = Date.now();
    this.db
      .prepare(
        `UPDATE migrations SET phase='done', verified=1, verify_detail=?, error=NULL,
           updated_at=?, finished_at=? WHERE id=?`,
      )
      .run(JSON.stringify(detail), now, now, id);
  }

  fail(id: number, error: string, detail: VerifyDetail | null): void {
    const now = Date.now();
    this.db
      .prepare(
        `UPDATE migrations SET phase='failed', verified=0, verify_detail=?, error=?,
           updated_at=?, finished_at=? WHERE id=?`,
      )
      .run(detail ? JSON.stringify(detail) : null, error, now, now, id);
  }
}

/** 迁移后台驱动器：定时器 + 事件 kick 共用同一串行守卫，重启后自动恢复未完成行 */
export class MigrationManager {
  private timer: NodeJS.Timeout | null = null;
  private running = false;
  /** 验证夹具用：每个阶段动作前的额外延迟（毫秒），用于确定性制造“迁移中重启”窗口 */
  phaseDelayMs = 0;

  constructor(
    private fwd: ForwarderStore,
    private migrations: MigrationStore,
    private kickSender: () => void,
  ) {}

  start(): void {
    if (this.timer) return;
    this.timer = setInterval(() => void this.tick(), config.forwarderTickMs);
    // 重启后立刻续跑，不必等第一个节拍
    void this.tick();
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
  }

  kick(): void {
    void this.tick();
  }

  async tick(): Promise<void> {
    if (this.running) return;
    this.running = true;
    try {
      const rows = this.migrations.active();
      for (const m of rows) {
        try {
          await this.advance(m);
        } catch (e) {
          const msg = (e as Error).message;
          this.migrations.recordError(m.id, msg);
          log('migration', `${m.migrationKey} [${m.phase}] 本拍未完成，下拍基于盘上状态续跑: ${msg}`);
        }
      }
    } catch (e) {
      log('migration', `tick error: ${(e as Error).message}`);
    } finally {
      this.running = false;
    }
  }

  private async gate(): Promise<void> {
    if (this.phaseDelayMs > 0) await sleep(this.phaseDelayMs);
  }

  private async advance(m: MigrationRow): Promise<void> {
    await this.gate();
    switch (m.phase) {
      case 'copying': {
        const r = await this.sweepCopy(m);
        this.migrations.setPhase(m.id, 'fencing', {
          copyPackets: r.packets, copyRecords: r.records, copyWatermark: r.watermark,
        });
        log('migration', `${m.migrationKey} 历史复制首轮完成：原包 ${r.packets} 个 / 记录 ${r.records} 条 -> fencing`);
        break;
      }
      case 'fencing': {
        const fence = await httpCall<FenceResp>(
          'POST', m.sourcePort, '/migrate/fence',
          { channel: m.channel, migrationKey: m.migrationKey }, 8000, m.sourceHost,
        );
        this.migrations.saveFenceResult(m.id, fence);
        this.migrations.setPhase(m.id, 'final_copy');
        log(
          'migration',
          `${m.migrationKey} 旧端围栏生效：wm=${fence.watermark}, accepted=${fence.accepted}, packets=${fence.packets} -> final_copy`,
        );
        break;
      }
      case 'final_copy': {
        const r = await this.sweepCopy(m);
        this.migrations.setPhase(m.id, 'switching', {
          copyPackets: r.packets, copyRecords: r.records, copyWatermark: r.watermark,
        });
        log('migration', `${m.migrationKey} 围栏后最终复制完成：原包 ${r.packets} 个 / 记录 ${r.records} 条 -> switching`);
        break;
      }
      case 'switching': {
        const superseded = this.migrations.cutover(m, Date.now());
        log(
          'migration',
          `${m.migrationKey} 交接完成：路由 ${endpoint(m.sourceHost, m.sourcePort)} -> ${endpoint(m.targetHost, m.targetPort)}，` +
            `作废旧在途包 ${superseded} 个（不等待旧 ACK）-> verifying`,
        );
        this.kickSender();
        break;
      }
      case 'verifying': {
        // 不足一包的尾部由迁移驱动器主动 force 组包，保证“未收记录按当前规格有序续投”自动收敛
        this.fwd.buildPacket(m.channel, true);
        this.kickSender();
        const c = this.fwd.converged(m.channel);
        if (c.pending !== 0 || c.inflight !== 0) return; // 下一拍继续等投递收敛
        const detail = await this.verify(m);
        if (detail.allPassed) {
          this.migrations.complete(m.id, detail);
          log(
            'migration',
            `${m.migrationKey} ✅ 迁移核对通过：原包键/序号边界/规格版本/负载归属全部一致，` +
              `新端 wm=${detail.target.watermark}，源摘要 ${detail.source.digest}=目标前缀 ${detail.target.digest}`,
          );
        } else {
          this.migrations.fail(m.id, `迁移核对未通过: ${detail.failedChecks.join(', ')}`, detail);
          log('migration', `${m.migrationKey} ❌ 迁移核对失败: ${detail.failedChecks.join(', ')}`);
        }
        break;
      }
      default:
        break;
    }
  }

  /** 键集分页复制一轮完整历史；导入幂等，任何一页失败都可整轮重跑 */
  private async sweepCopy(m: MigrationRow): Promise<{ packets: number; records: number; watermark: number }> {
    let cursor: { firstSeq: number; packetKey: string } | null = null;
    let packetsTotal = 0;
    let recordsTotal = 0;
    let maxLastSeq = 0;
    for (let page = 0; page < MAX_PAGES; page++) {
      const q = new URLSearchParams({ channel: m.channel, limit: String(COPY_PAGE_LIMIT) });
      if (cursor) {
        q.set('cursorFirstSeq', String(cursor.firstSeq));
        q.set('cursorPacketKey', cursor.packetKey);
      }
      const exp = await httpCall<ExportResp>(
        'GET', m.sourcePort, `/migrate/export?${q.toString()}`, undefined, 10000, m.sourceHost,
      );
      if (exp.packets.length === 0) break;
      await httpCall(
        'POST', m.targetPort, '/migrate/import',
        { migrationKey: m.migrationKey, channel: m.channel, packets: exp.packets },
        15000, m.targetHost,
      );
      packetsTotal += exp.packets.length;
      for (const p of exp.packets) {
        recordsTotal += p.records.length;
        if (p.lastSeq > maxLastSeq) maxLastSeq = p.lastSeq;
      }
      this.migrations.recordCopyProgress(m.id, packetsTotal, recordsTotal, maxLastSeq);
      cursor = exp.nextCursor;
      if (!cursor) break;
    }
    return { packets: packetsTotal, records: recordsTotal, watermark: maxLastSeq };
  }

  /** 交接后核对：原包键、序号边界、规格版本、负载归属、摘要、新规格续投 */
  private async verify(m: MigrationRow): Promise<VerifyDetail> {
    const q = `?channel=${encodeURIComponent(m.channel)}`;
    const [src, tgt] = await Promise.all([
      httpCall<ManifestResp>('GET', m.sourcePort, `/migrate/manifest${q}`, undefined, 10000, m.sourceHost),
      httpCall<ManifestResp>('GET', m.targetPort, `/migrate/manifest${q}`, undefined, 10000, m.targetHost),
    ]);
    const ch = this.fwd.getChannel(m.channel);
    if (!ch) throw new Error(`forwarder 缺少通道 ${m.channel}`);
    const assignedMax = this.fwd.maxAssignedSeq(m.channel);
    // 只核对“已完整收下”的原包；旧端可能还有 buffered 缺口包，它们不属于已收历史，
    // 其记录在交接后由转发端按当前规格重组投给新端（与 3.3 同一套裁决）。
    const srcAcceptedPackets = src.packets.filter((p) => p.state === 'accepted');
    const srcKeys = new Set(srcAcceptedPackets.map((p) => p.packetKey));
    const tgtByKey = new Map(tgt.packets.map((p) => [p.packetKey, p]));
    const tgtRecBySeq = new Map(tgt.records.map((r) => [r.seq, r]));

    const checks: Record<string, boolean> = {};
    const failedChecks: string[] = [];
    const add = (name: string, ok: boolean, info = ''): void => {
      checks[name] = ok;
      if (!ok) failedChecks.push(info ? `${name}(${info})` : name);
    };

    add('source_fence_active', src.fenced === true && src.migrationKey === m.migrationKey,
      `fenced=${src.fenced},key=${src.migrationKey ?? '-'}`);

    const srcPrefixOk = isExactPrefix(src.records.map((r) => r.seq), src.watermark);
    add('source_sequence_boundary',
      src.watermark === m.sourceWatermark && src.records.length === src.watermark && srcPrefixOk,
      `wm=${src.watermark}/fence=${m.sourceWatermark},records=${src.records.length}`);

    let keysOk = true;
    const keyDiffs: string[] = [];
    for (const sp of srcAcceptedPackets) {
      const tp = tgtByKey.get(sp.packetKey);
      if (!tp) {
        keysOk = false;
        keyDiffs.push(`missing:${sp.packetKey}`);
        continue;
      }
      if (tp.specVersion !== sp.specVersion || tp.firstSeq !== sp.firstSeq || tp.lastSeq !== sp.lastSeq
        || JSON.stringify(tp.seqs) !== JSON.stringify(sp.seqs)) {
        keysOk = false;
        keyDiffs.push(`meta:${sp.packetKey}`);
      }
    }
    add('original_packet_keys_and_boundaries', keysOk, keyDiffs.slice(0, 3).join(';'));

    let attrOk = true;
    const attrDiffs: string[] = [];
    for (const sr of src.records) {
      const tr = tgtRecBySeq.get(sr.seq);
      if (!tr || tr.payload !== sr.payload || tr.packetKey !== sr.packetKey) {
        attrOk = false;
        attrDiffs.push(`seq=${sr.seq}`);
      }
    }
    add('payload_ownership_matches', attrOk, attrDiffs.slice(0, 3).join(';'));

    const tgtPrefixOk = isExactPrefix(tgt.records.map((r) => r.seq), assignedMax);
    add('target_full_history_contiguous',
      tgt.watermark === assignedMax && tgt.records.length === assignedMax && tgtPrefixOk,
      `targetWm=${tgt.watermark},records=${tgt.records.length},assignedMax=${assignedMax}`);

    const newSpecOk = tgt.packets
      .filter((p) => !srcKeys.has(p.packetKey))
      .every((p) => p.specVersion === ch.spec_version);
    add('tail_redelivered_at_current_spec', newSpecOk, `currentSpecVersion=${ch.spec_version}`);

    const digestOf = (recs: { seq: number; packetKey: string; payload: string }[]): string =>
      createHash('sha256')
        .update(recs.map((r) => `${r.seq}:${r.packetKey}:${r.payload}`).join('\n'))
        .digest('hex')
        .slice(0, 16);
    const srcDigest = digestOf(src.records);
    const tgtPrefixDigest = digestOf(tgt.records.filter((r) => r.seq <= src.watermark));
    add('history_digest_match', srcDigest === tgtPrefixDigest, `${srcDigest}!=${tgtPrefixDigest}`);

    return {
      checkedAt: Date.now(),
      migrationKey: m.migrationKey,
      checks,
      failedChecks,
      allPassed: failedChecks.length === 0,
      source: {
        watermark: src.watermark,
        acceptedCount: src.acceptedCount,
        packetCount: srcAcceptedPackets.length,
        specVersions: [...new Set(srcAcceptedPackets.map((p) => p.specVersion))].sort((a, b) => a - b),
        digest: srcDigest,
      },
      target: {
        watermark: tgt.watermark,
        acceptedCount: tgt.acceptedCount,
        packetCount: tgt.packets.length,
        specVersions: [...new Set(tgt.packets.map((p) => p.specVersion))].sort((a, b) => a - b),
        digest: tgtPrefixDigest,
      },
      currentSpecVersion: ch.spec_version,
    };
  }
}

function isExactPrefix(seqs: number[], wm: number): boolean {
  if (wm <= 0) return seqs.length === 0;
  if (seqs.length !== wm) return false;
  return seqs.every((s, i) => s === i + 1);
}

function endpoint(host: string, port: number): string {
  return `${host}:${port}`;
}
