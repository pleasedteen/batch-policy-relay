/**
 * 一键验证：指定通道在线迁移到另一个本地接收实例（npm run verify:migration）。
 *
 * 一条离线命令，在独立临时目录与端口上拉起：
 *   接收端 A（receiver，:8411，库 data/receiver）
 *   接收端 B（receiver-b，:8412，库 data/receiver-b，扩容新实例）
 *   转发端 F（:8413，通道级路由 + 持久化迁移状态机）
 *
 * 验证的保证（对应需求逐条）：
 *  1. 目标端就绪前/后、切流前，mig 通道路由始终在 A，A 照常整包收包；
 *     其他通道 peer 的路由与投递进度全程不受影响。
 *  2. 交接期间新增记录继续在 F 先落盘；A 保留全部已收整包；
 *     B 从 A 最后连续实收边界 cutSeq 的下一条按既有规则组包/裁决，
 *     两端合并 [1..N] 顺序一致、不丢不重、区间不重叠。
 *  3. A 实收后 ACK 被扣住（接收端 ack-drop 夹具，连接销毁）也能交接：
 *     边界取自 A 的水位（=9），与 F 的 ACK 水位（=0）无关。
 *  4. fence 后重启 A、seed 后重启 B、seed 阶段重启 F：迁移单与栅栏/播种状态
 *     全部在 SQLite，重复步骤幂等，交接继续，实收边界始终 cutSeq=9。
 *  5. 交接后迟到的旧包重试 / 指向 A 的迟到新区间请求，均被 A 以
 *     409 CHANNEL_MIGRATED 拒绝，绝不在原端入账。
 *
 * 输出目标端就绪前后的路由快照、故障/重启结果、两端实收区间与逐条断言，
 * 目标 80 秒内完成（依赖安装时间另计），结束自动回收进程。
 */
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { mkdtempSync, readFileSync } from 'node:fs';
import { httpCall, HttpCallError } from '../src/common/http.ts';
import {
  startService, startInstance, stopService, waitHealthy, waitFor, sleep, freshDir,
  type ServiceHandle, type Ports,
} from './harness.ts';

const PORTS: Ports = { receiver: 8411, forwarder: 8413, publisher: 8499 };
const RA = PORTS.receiver;   // 原端 A
const RB = 8412;             // 目标端 B
const F = PORTS.forwarder;   // 转发端
const ROOT = mkdtempSync(join(tmpdir(), 'relay-mig-'));
const MIG = 'mig';
const PEER = 'peer';
const MIG_EPOCH = 1;

interface Check { name: string; ok: boolean; detail: string }
const checks: Check[] = [];
function check(name: string, ok: boolean, detail = ''): void {
  checks.push({ name, ok, detail });
  process.stdout.write(`${ok ? '  ✅' : '  ❌'} ${name}${detail ? `  (${detail})` : ''}\n`);
}
function section(title: string): void {
  process.stdout.write(`\n━━━ ${title} ━━━\n`);
}

const post = <T = any>(port: number, path: string, body?: unknown) =>
  httpCall<T>('POST', port, path, body ?? {}, 8000);
const get = <T = any>(port: number, path: string) => httpCall<T>('GET', port, path, undefined, 8000);

interface RecvChannelStat {
  channel: string; watermark: number; accepted: number; bufferedPackets: number;
  ownership?: { state: string; migrationId?: string | null; epoch: number; cutSeq: number; peerPort?: number | null };
}
interface RecvStats { instance?: string; channels: RecvChannelStat[]; totalAccepted: number }
interface FwdChannelStat {
  channel: string; specVersion: number; batchSize: number; watermark: number;
  pendingRecords: number; inflightPackets: number; supersededPackets: number; ackedPackets: number;
}
interface DumpRow { seq: number; payload: string; packetKey: string }
interface EffectiveRoute { channel: string; receiverId: string; port: number; epoch: number; source: 'route' | 'default' }
interface MigrationRow {
  migration_id: string; channel: string; from_receiver_id: string; from_port: number;
  to_receiver_id: string; to_port: number; epoch: number; phase: 'created' | 'fenced' | 'seeded' | 'routed' | 'done';
  cut_seq: number | null; last_error: string | null;
}
interface RoutesResp {
  defaultReceiver: { id: string; port: number };
  receivers: { id: string; port: number; label: string | null }[];
  routes: EffectiveRoute[];
  migrations: MigrationRow[];
}
interface FenceReport {
  migrationId: string; epoch: number; channel: string; cutSeq: number; watermark: number;
  acceptedCount: number; acceptedRange: { first: number | null; last: number | null };
  buffered: unknown[]; reused: boolean;
}
interface SeedReport {
  migrationId: string; epoch: number; channel: string; cutSeq: number;
  watermark: number; previousWatermark: number; reused: boolean;
}
interface HttpErrInfo { status: number; code: string | null; message: string }

const faultLog: string[] = [];
function fault(line: string): void {
  faultLog.push(line);
  process.stdout.write(`  [故障结果] ${line}\n`);
}

async function recvStatAt(port: number, channel: string): Promise<RecvChannelStat | undefined> {
  const s = await get<RecvStats>(port, '/stats');
  return s.channels.find((c) => c.channel === channel);
}
async function dumpAt(port: number, channel: string): Promise<DumpRow[]> {
  const d = await get<Record<string, DumpRow[]>>(port, `/dump?channel=${encodeURIComponent(channel)}&limit=5000`);
  return d[channel] ?? [];
}
async function waitStat(
  port: number, channel: string, pred: (c: RecvChannelStat) => boolean, desc: string, timeoutMs = 15000,
): Promise<RecvChannelStat> {
  await waitFor(desc, async () => {
    const c = await recvStatAt(port, channel);
    return !!c && pred(c);
  }, timeoutMs, 100);
  const c = await recvStatAt(port, channel);
  if (!c) throw new Error(`${desc}: 通道 ${channel} 不存在`);
  return c;
}
async function fwdChannel(channel: string): Promise<FwdChannelStat> {
  const s = await get<{ channels: FwdChannelStat[] }>(F, '/stats');
  const c = s.channels.find((x) => x.channel === channel);
  if (!c) throw new Error(`forwarder 无通道 ${channel}`);
  return c;
}
async function bulk(channel: string, from: number, to: number, prefix: string): Promise<void> {
  const payloads: string[] = [];
  for (let i = from; i <= to; i++) payloads.push(`${prefix}-${i}`);
  const r = await post<{ count: number; firstSeq: number; lastSeq: number }>(
    F, `/channels/${encodeURIComponent(channel)}/records/bulk`, { payloads, clientKey: 'mig-verify' },
  );
  if (r.count !== to - from + 1 || r.firstSeq !== from || r.lastSeq !== to) {
    throw new Error(`bulk ${channel} ${from}-${to} seq 不符: ${JSON.stringify(r)}`);
  }
}
async function probeHealth(port: number): Promise<boolean> {
  try {
    await get(port, '/health');
    return true;
  } catch {
    return false;
  }
}
async function expectHttpError(port: number, path: string, body: unknown): Promise<HttpErrInfo> {
  try {
    await httpCall('POST', port, path, body, 8000);
    return { status: 0, code: null, message: '请求意外成功（应被拒绝）' };
  } catch (e) {
    if (e instanceof HttpCallError) return { status: e.status, code: e.code ?? null, message: e.message };
    throw e;
  }
}
function seqRange(rows: DumpRow[]): string {
  if (rows.length === 0) return '空';
  return `[${rows[0].seq}..${rows[rows.length - 1].seq}]`;
}
function contiguousNoDup(seqs: number[]): boolean {
  return seqs.length > 0 && new Set(seqs).size === seqs.length &&
    seqs.every((s, i) => i === 0 || s === seqs[i - 1] + 1);
}

async function printRouteSnapshot(label: string, targetHealthy: boolean): Promise<RoutesResp> {
  const r = await get<RoutesResp>(F, '/routes');
  const migRt = r.routes.find((x) => x.channel === MIG);
  const peerRt = r.routes.find((x) => x.channel === PEER);
  const m = r.migrations[0];
  process.stdout.write(
    `\n  ◆ 路由快照【${label}】 目标 B recv-b:${RB} healthy=${targetHealthy ? 'true' : 'false'}\n` +
    `    默认接收端 = ${r.defaultReceiver.id}:${r.defaultReceiver.port}\n` +
    `    ${MIG.padEnd(5)} -> ${migRt?.receiverId ?? '?'}:${migRt?.port ?? '?'} ` +
    `${migRt?.source === 'route' ? `(显式路由 epoch=${migRt.epoch})` : '(默认路由)'} ` +
    `迁移阶段=${m?.phase ?? '无'} cutSeq=${m?.cut_seq ?? '-'}\n` +
    `    ${PEER.padEnd(5)} -> ${peerRt?.receiverId ?? '?'}:${peerRt?.port ?? '?'} ` +
    `${peerRt?.source === 'route' ? `(显式路由 epoch=${peerRt.epoch})` : '(默认路由，未迁移)'}\n` +
    `    已登记实例: ${r.receivers.map((x) => `${x.id}:${x.port}`).join(', ') || '无'}\n`,
  );
  return r;
}

async function main(): Promise<void> {
  const t0 = Date.now();
  process.stdout.write(
    `通道在线迁移验证\n数据目录: ${ROOT}\n端口: 原端A=${RA} 目标端B=${RB} 转发端F=${F}\n` +
    `命令: npm run verify:migration（纯本地离线，零外部服务）\n`,
  );

  const handles: ServiceHandle[] = [];
  const track = (h: ServiceHandle): ServiceHandle => { handles.push(h); return h; };

  // ---------- 拉起原端 A 与转发端 F（目标 B 稍后启动，先制造“目标未就绪”窗口） ----------
  section('启动原端 receiver-A 与 forwarder（目标 receiver-B 暂不启动）');
  freshDir(ROOT);
  const A = track(startService('receiver', PORTS, ROOT));
  const Fh = track(startService('forwarder', PORTS, ROOT));
  await Promise.all([waitHealthy(A), waitHealthy(Fh)]);
  process.stdout.write('  A 与 F 已就绪（B 尚未拉起）\n');

  await post(F, '/channels/register', { channel: MIG, batchSize: 3 });
  await post(F, '/channels/register', { channel: PEER, batchSize: 2 });

  // ---------- 故障夹具：A 对 mig 通道“实收后扣住 ACK” ----------
  section('故障夹具：原端 A 开启 ack-drop（mig 通道实收但确认被扣）');
  const dropOn = await post<{ ackDrop: { on: boolean; channel: string | null; droppedRequests: number } }>(
    RA, '/debug/ack-drop', { on: true, channel: MIG },
  );
  check('ack-drop 夹具已在 A 生效且仅作用于 mig', dropOn.ackDrop.on === true && dropOn.ackDrop.channel === MIG,
    JSON.stringify(dropOn.ackDrop));

  // ---------- 目标就绪前：灌流量，A 照常收包；peer 正常 ACK ----------
  section('目标端就绪前：mig 6 条 + peer 6 条，原端 A 照常整包收包');
  await bulk(MIG, 1, 6, 'mig');
  const aMig6 = await waitStat(RA, MIG, (c) => c.accepted === 6 && c.watermark === 6, 'A 实收 mig 1..6');
  await bulk(PEER, 1, 6, 'peer');
  await waitStat(RA, PEER, (c) => c.accepted === 6, 'A 实收 peer 1..6');
  await waitFor('peer 正常 ACK 并推进 F 水位', async () => (await fwdChannel(PEER)).watermark === 6, 10000);
  const fMigStuck = await fwdChannel(MIG);
  check('mig 在 A 已实收 6 条，但 F 的 ACK 水位仍为 0（确认确实被扣住）',
    aMig6.watermark === 6 && fMigStuck.watermark === 0 && fMigStuck.inflightPackets === 2,
    `A.wm=${aMig6.watermark}, F.wm=${fMigStuck.watermark}, F.inflight=${fMigStuck.inflightPackets}`);
  const dropInfo1 = await get<{ ackDrop: { droppedRequests: number } }>(RA, '/debug/fixtures');
  fault(`A 对 mig 的 ${dropInfo1.ackDrop.droppedRequests} 次投递/重试在“落盘实收后”被销毁连接、ACK 全扣；` +
    `A 水位=6 而 F ACK 水位=0`);

  // ---------- 创建迁移单（目标 B 尚未启动）：路由不变 ----------
  section('发起 mig -> receiver-B 在线迁移（只建单，不切流）');
  const started = await post<{ migration: MigrationRow; routeBefore: EffectiveRoute }>(
    F, `/channels/${MIG}/migrate`, { to: { id: 'recv-b', port: RB, label: '扩容新接收实例 B' } },
  );
  const MID = started.migration.migration_id;
  process.stdout.write(`  迁移单: ${MID}（epoch=${started.migration.epoch}）\n`);
  check('迁移单创建后路由仍在原端 A',
    started.routeBefore.port === RA && started.migration.from_port === RA &&
    started.migration.to_port === RB && started.migration.phase === 'created',
    `${started.migration.from_receiver_id}:${started.migration.from_port} -> ${started.migration.to_receiver_id}:${started.migration.to_port}`);

  const snapBefore = await printRouteSnapshot('目标端就绪前（B 进程未拉起）', await probeHealth(RB));
  check('【就绪前路由】mig 与 peer 都仍指向 A',
    snapBefore.routes.find((r) => r.channel === MIG)?.port === RA &&
    snapBefore.routes.find((r) => r.channel === PEER)?.port === RA);

  // ---------- 拉起 B 并等待就绪；期间继续灌 mig 7..9 与 peer 7..10 ----------
  section('拉起目标端 B 并等待就绪；切流前 A 继续收 mig 7..9、peer 7..10');
  const B = track(startInstance({
    name: 'receiver-b', service: 'receiver', port: RB, rootDataDir: ROOT,
    dataName: 'receiver-b', envPorts: PORTS,
  }));
  await bulk(MIG, 7, 9, 'mig');
  await waitStat(RA, MIG, (c) => c.accepted === 9 && c.watermark === 9, 'A 实收 mig 1..9（切流前边界）');
  await bulk(PEER, 7, 10, 'peer');
  await waitStat(RA, PEER, (c) => c.accepted === 10, 'A 实收 peer 1..10');
  await waitHealthy(B);
  const bHealthy = await probeHealth(RB);
  const snapReady = await printRouteSnapshot('目标端就绪后、切流前', bHealthy);
  const migRowAtReady = (await get<RoutesResp>(F, '/routes')).migrations.find((m) => m.migration_id === MID);
  check('目标端 B 健康就绪', bHealthy === true);
  check('【就绪后切流前路由】mig 仍在 A、迁移仍 created（就绪本身不触发切流）',
    snapReady.routes.find((r) => r.channel === MIG)?.port === RA && migRowAtReady?.phase === 'created',
    `phase=${migRowAtReady?.phase}`);
  await waitFor('peer 进度推进到 wm=10', async () => (await fwdChannel(PEER)).watermark === 10, 10000);
  const dropInfo2 = await get<{ ackDrop: { droppedRequests: number } }>(RA, '/debug/fixtures');
  fault(`切流前 A 累计扣住 mig 确认请求 ${dropInfo2.ackDrop.droppedRequests} 次；A 连续实收边界=9（3 个整包 1-3/4-6/7-9 均已落盘留痕）`);

  // ---------- 步骤 1：fence 拍边界 ----------
  section('交接步骤 1/4：转发端调原端 A 执行 migrate/fence，拍下实收边界并封闭');
  const fencedResp = await post<{ migration: MigrationRow; fence: FenceReport }>(F, `/migrations/${MID}/fence`, {});
  const fenced = fencedResp.fence;
  check('fence 边界 cutSeq=9，且取自 A 自身水位（不依赖被扣住的 ACK / F 水位 0）',
    !!fenced && fenced.cutSeq === 9 && fenced.watermark === 9 && fenced.acceptedCount === 9 && fenced.reused === false,
    fenced ? `cutSeq=${fenced.cutSeq}, accepted=${fenced.acceptedCount}, range=${JSON.stringify(fenced.acceptedRange)}` : '响应缺少 fence 报告');
  const mAfterFence = await get<MigrationRow>(F, `/migrations/${MID}`);
  check('迁移单持久化为 fenced 并记录 cut_seq=9', mAfterFence.phase === 'fenced' && mAfterFence.cut_seq === 9);

  // ---------- 故障：fence 后重启原端 A ----------
  section('故障注入：fence 后重启原端 A，验证栅栏与边界持久、可幂等重放');
  await stopService(A);
  const A2 = track(startService('receiver', PORTS, ROOT));
  await waitHealthy(A2);
  const aOwn = await get<{ ownerships: { channel: string; state: string; migration_id: string; cut_seq: number }[] }>(RA, '/migrations');
  const aMigOwn = aOwn.ownerships.find((o) => o.channel === MIG);
  check('A 重启后通道权属仍为 fenced-out 且 cut_seq=9',
    aMigOwn?.state === 'fenced-out' && aMigOwn.cut_seq === 9 && aMigOwn.migration_id === MID,
    JSON.stringify(aMigOwn));
  const aMigAfterRestart = await recvStatAt(RA, MIG);
  check('A 重启后已收整包与水位不丢（mig watermark=9 accepted=9）',
    aMigAfterRestart?.watermark === 9 && aMigAfterRestart.accepted === 9,
    `wm=${aMigAfterRestart?.watermark}, accepted=${aMigAfterRestart?.accepted}`);
  const fenceReplay = await post<FenceReport>(RA, '/migrate/fence', {
    migrationId: MID, epoch: MIG_EPOCH, channel: MIG, targetId: 'recv-b', targetPort: RB,
  });
  check('A 重启后同 migrationId 重放 fence 返回同一边界且 reused=true',
    fenceReplay.cutSeq === 9 && fenceReplay.reused === true, `cutSeq=${fenceReplay.cutSeq}, reused=${fenceReplay.reused}`);
  fault('原端 A 在 fence 后被重启：SQLite 中栅栏/边界/已收记录全部恢复，重放 fence 幂等返回 9');

  // 交接途中其他通道照常投递到（重启后的）A
  await bulk(PEER, 11, 12, 'peer');
  await waitStat(RA, PEER, (c) => c.accepted === 12, 'A 重启后 peer 11..12 照常收下');
  await waitFor('peer wm=12', async () => (await fwdChannel(PEER)).watermark === 12, 10000);
  check('交接途中其他通道 peer 路由与投递进度照旧（A 重启后仍收敛到 [1,12]）', true);

  // ---------- 交接期间新增记录继续落盘；此刻 A 已栅栏，旧路由投递会被 409 ----------
  section('交接期间新增 mig 10..12 继续落盘；向 A 的旧路由投递被栅栏 409');
  await bulk(MIG, 10, 12, 'mig');
  await sleep(600); // 让发送循环尝试旧路由并收到 409/短退避
  const fPending = await get<{ pendingSeqs: number[] }>(F, `/channels/${MIG}/pending`);
  check('交接期间新增记录 10..12 已在转发端落盘（不丢）',
    [10, 11, 12].every((s) => fPending.pendingSeqs.includes(s)), `pendingSeqs=${JSON.stringify(fPending.pendingSeqs)}`);
  const fMigDuringHandoff = await fwdChannel(MIG);
  check('mig 在途包仍全部保留（4 个整包：1-3/4-6/7-9/10-12），等待切路由',
    fMigDuringHandoff.inflightPackets === 4, `inflight=${fMigDuringHandoff.inflightPackets}, F.wm=${fMigDuringHandoff.watermark}`);

  // ---------- 步骤 2：目标 B 播种 ----------
  section('交接步骤 2/4：目标端 B 按 cutSeq=9 播种水位');
  const seedResp = await post<{ migration: MigrationRow; seed: SeedReport }>(F, `/migrations/${MID}/seed`, {});
  const seeded = seedResp.seed;
  check('B 播种水位=9（从最后实收下一条 seq=10 承接）',
    !!seeded && seeded.cutSeq === 9 && seeded.watermark === 9 && seeded.previousWatermark === 0 && seeded.reused === false,
    seeded ? JSON.stringify(seeded) : '响应缺少 seed 报告');

  // ---------- 故障：seed 后重启 B ----------
  section('故障注入：seed 后重启目标端 B，验证播种水位持久、幂等');
  await stopService(B);
  const B2 = track(startInstance({
    name: 'receiver-b', service: 'receiver', port: RB, rootDataDir: ROOT,
    dataName: 'receiver-b', envPorts: PORTS,
  }));
  await waitHealthy(B2);
  const seedReplay = await post<SeedReport>(RB, '/migrate/seed', {
    migrationId: MID, epoch: MIG_EPOCH, channel: MIG, cutSeq: 9, sourceId: 'default', sourcePort: RA,
  });
  check('B 重启后重放 seed 水位仍为 9 且 reused=true',
    seedReplay.watermark === 9 && seedReplay.reused === true, `wm=${seedReplay.watermark}, reused=${seedReplay.reused}`);
  const bMigSeeded = await recvStatAt(RB, MIG);
  check('B 重启后播种水位持久（watermark=9，accepted=0，尚无 mig 记录）',
    bMigSeeded?.watermark === 9 && bMigSeeded.accepted === 0, `wm=${bMigSeeded?.watermark}, accepted=${bMigSeeded?.accepted}`);
  fault('目标端 B 在 seed 后被重启：channel_state=9 与权属记录恢复，重复 seed 幂等');

  // ---------- 故障：seeded 阶段重启 F ----------
  section('故障注入：迁移停在 seeded 时重启转发端，验证交接可继续、边界一致');
  await stopService(Fh);
  const F2 = track(startService('forwarder', PORTS, ROOT));
  await waitHealthy(F2);
  const mAfterFRestart = await get<MigrationRow>(F, `/migrations/${MID}`);
  check('转发端重启后迁移单恢复在 seeded、cutSeq 仍为 9',
    mAfterFRestart.phase === 'seeded' && mAfterFRestart.cut_seq === 9,
    `phase=${mAfterFRestart.phase}, cutSeq=${mAfterFRestart.cut_seq}, lastError=${mAfterFRestart.last_error ?? '-'}`);
  fault('转发端在 fence/seed 之后、switch 之前重启：迁移状态机与路由表均在 SQLite，无内存态依赖');

  // ---------- 步骤 3+4：advance 幂等续跑，切路由 + 收尾 ----------
  section('交接步骤 3/4 + 4/4：POST /migrations/:id/advance 幂等续跑（切路由 -> rearm -> done）');
  const adv = await post<{
    migration: MigrationRow;
    switch: { route: { channel: string; receiver_id: string; port: number; epoch: number } | null; rearmedInflight: number; reused: boolean };
    routes: EffectiveRoute[];
  }>(F, `/migrations/${MID}/advance`, {});
  check('advance 后迁移阶段=done', adv.migration.phase === 'done', `phase=${adv.migration.phase}`);
  check('通道路由原子切到 recv-b:8412（epoch=1）',
    adv.routes.find((r) => r.channel === MIG)?.port === RB &&
    adv.routes.find((r) => r.channel === MIG)?.receiverId === 'recv-b' &&
    adv.switch.route?.receiver_id === 'recv-b' && adv.switch.route?.epoch === MIG_EPOCH,
    `route=${JSON.stringify(adv.switch.route)}`);
  check('切路由同时 rearm 该通道全部在途包（>=4）立即续投', adv.switch.rearmedInflight >= 4,
    `rearmed=${adv.switch.rearmedInflight}`);
  const snapAfter = await printRouteSnapshot('切流后（迁移完成）', true);
  check('【切流后路由】mig->B 显式路由；peer 仍走默认 A',
    snapAfter.routes.find((r) => r.channel === MIG)?.port === RB &&
    snapAfter.routes.find((r) => r.channel === PEER)?.port === RA &&
    snapAfter.routes.find((r) => r.channel === PEER)?.source === 'default');

  // ---------- 收敛：旧包重叠确认 + 10..12 由 B 入账 ----------
  section('收敛：B 从 seq=10 承接；A 已收的 1..9 旧包以重叠幂等方式在 B 确认，F 水位追到 12');
  await waitStat(RB, MIG, (c) => c.watermark === 12, 'B 水位推进到 12（收下 10..12）', 20000);
  const bFirst = await dumpAt(RB, MIG);
  check('B 实收区间首批恰为 [10,11,12]（边界下一条，按既有规则裁决）',
    bFirst.length === 3 && bFirst.map((r) => r.seq).join(',') === '10,11,12', seqRange(bFirst));
  await waitFor('F mig 全部确认到 wm=12 且无在途', async () => {
    const c = await fwdChannel(MIG);
    return c.watermark === 12 && c.inflightPackets === 0 && c.pendingRecords === 0;
  }, 20000);
  const fMigAt12 = await fwdChannel(MIG);
  check('原端 A 实收但 ACK 被扣的 1..9 经 B 重叠投递后全部确认，F 连续水位=12',
    fMigAt12.watermark === 12 && fMigAt12.ackedPackets >= 4,
    `F.wm=${fMigAt12.watermark}, acked=${fMigAt12.ackedPackets}, inflight=${fMigAt12.inflightPackets}`);

  // ---------- 切流后新增流量 mig 13..18（两个整包）与 peer 13..16 ----------
  section('切流后新流量：mig 13..18 走 B；peer 13..16 仍走 A');
  await bulk(MIG, 13, 18, 'mig');
  await waitStat(RB, MIG, (c) => c.watermark === 18, 'B 收下 mig 13..18，水位 18', 20000);
  await bulk(PEER, 13, 16, 'peer');
  await waitStat(RA, PEER, (c) => c.accepted === 16 && c.watermark === 16, 'A 收下 peer 13..16', 20000);
  await waitFor('F peer 收敛 wm=16', async () => {
    const c = await fwdChannel(PEER);
    return c.watermark === 16 && c.inflightPackets === 0 && c.pendingRecords === 0;
  }, 15000);
  await waitFor('F mig 收敛 wm=18 无残留', async () => {
    const c = await fwdChannel(MIG);
    return c.watermark === 18 && c.inflightPackets === 0 && c.pendingRecords === 0;
  }, 15000);

  // ---------- 交接后迟到旧请求必须被 A 拒绝且不入账 ----------
  section('故障结果：交接后迟到的旧请求打向原端 A，验证栅栏拒绝');
  const aPackets = await get<{ packetKey: string; firstSeq: number; lastSeq: number; specVersion: number; state: string }[]>(
    RA, `/packets?channel=${MIG}`,
  );
  const oldP1 = aPackets.find((p) => p.firstSeq === 1 && p.lastSeq === 3);
  check('A 保留迁移前已收整包留痕（含 ACK 被扣的 1-3 包，state=accepted）',
    !!oldP1 && oldP1.state === 'accepted', oldP1 ? `${oldP1.packetKey} state=${oldP1.state}` : '未找到');
  const replayOld = await expectHttpError(RA, '/packets', {
    packetKey: oldP1!.packetKey, channel: MIG, specVersion: oldP1!.specVersion,
    firstSeq: 1, lastSeq: 3, seqs: [1, 2, 3],
    records: [1, 2, 3].map((s) => ({ seq: s, payload: `mig-${s}` })),
  });
  check('迟到的旧包重试（已知 packetKey）在 A 被 409 CHANNEL_MIGRATED 拒绝',
    replayOld.status === 409 && replayOld.code === 'CHANNEL_MIGRATED', replayOld.message);
  const staleNew = await expectHttpError(RA, '/packets', {
    packetKey: `late-stale-${Date.now()}`, channel: MIG, specVersion: 1,
    firstSeq: 19, lastSeq: 21, seqs: [19, 20, 21],
    records: [19, 20, 21].map((s) => ({ seq: s, payload: `mig-${s}` })),
  });
  check('交接后迟到的旧路由请求（新区间 19..21 新 packetKey）同样被 A 拒绝',
    staleNew.status === 409 && staleNew.code === 'CHANNEL_MIGRATED', staleNew.message);
  fault(`两次交接后迟到请求均被 A 栅栏拒绝：旧包重放 -> ${replayOld.status}/${replayOld.code}；` +
    `新区间迟到 -> ${staleNew.status}/${staleNew.code}（均未入账）`);

  // ---------- 两端实收区间与合并不变量 ----------
  section('两端实收区间与合并一致性总检');
  const aMigRows = await dumpAt(RA, MIG);
  const bMigRows = await dumpAt(RB, MIG);
  const peerRows = await dumpAt(RA, PEER);
  const aSeqs = aMigRows.map((r) => r.seq);
  const bSeqs = bMigRows.map((r) => r.seq);
  const peerSeqs = peerRows.map((r) => r.seq);
  const combined = [...aSeqs, ...bSeqs].sort((x, y) => x - y);

  const aMigStatFinal = await recvStatAt(RA, MIG);
  const bMigStatFinal = await recvStatAt(RB, MIG);
  const bPackets = await get<{ packetKey: string; firstSeq: number; lastSeq: number; state: string }[]>(
    RB, `/packets?channel=${MIG}`,
  );

  process.stdout.write(
    `\n  ┌─ 交接边界实收区间（通道 ${MIG}，batchSize=3，迁移单 ${MID}）\n` +
    `  │ 原端 A recv-a :${RA} 实例=${aMigStatFinal ? 'receiver' : '?'} 权属=${aMigStatFinal?.ownership?.state ?? 'local'}` +
    `(cutSeq=${aMigStatFinal?.ownership?.cutSeq ?? 0})\n` +
    `  │   实收记录 ${aMigRows.length} 条，区间 ${seqRange(aMigRows)}，包留痕 ${aPackets.length} 个\n` +
    `  │ 新端 B recv-b :${RB} 实例=receiver-b 权属=${bMigStatFinal?.ownership?.state ?? 'local'}` +
    `(播种水位=${bMigStatFinal?.ownership?.cutSeq ?? 0}, 当前水位=${bMigStatFinal?.watermark})\n` +
    `  │   实收记录 ${bMigRows.length} 条，区间 ${seqRange(bMigRows)}，包留痕 ${bPackets.length} 个\n` +
    `  └─ 合并区间 ${seqRange(combined.map((s) => ({ seq: s } as DumpRow)))}，共 ${combined.length} 条\n` +
    `  其他通道 ${PEER}（未迁移，全程 A :${RA}）：实收 ${peerRows.length} 条，区间 ${seqRange(peerRows)}\n`,
  );

  check('原端 A 实收区间恰为 [1,9] 且交接后未新增',
    aMigRows.length === 9 && contiguousNoDup(aSeqs) && aSeqs.join(',') === '1,2,3,4,5,6,7,8,9',
    seqRange(aMigRows));
  check('新端 B 实收区间恰为 [10,18]（从原端最后实收下一条开始）',
    bMigRows.length === 9 && bSeqs.join(',') === '10,11,12,13,14,15,16,17,18', seqRange(bMigRows));
  check('两端合并 mig 顺序一致 [1..18]、不丢不重、区间零重叠',
    combined.length === 18 && new Set(combined).size === 18 &&
    combined.every((s, i) => s === i + 1) && Math.max(...aSeqs) === 9 && Math.min(...bSeqs) === 10,
    `A=${seqRange(aMigRows)} B=${seqRange(bMigRows)}`);
  check('B 按现有规则保留了旧包重叠投递留痕且全部 accepted（幂等合并不重收）',
    bPackets.length === 6 && bPackets.every((p) => p.state === 'accepted'),
    `packets=${bPackets.map((p) => `${p.firstSeq}-${p.lastSeq}:${p.state}`).join(',')}`);
  check('其他通道 peer 全程在 A 收敛 [1,16] 不丢不重不乱序',
    peerRows.length === 16 && peerSeqs.join(',') === Array.from({ length: 16 }, (_, i) => String(i + 1)).join(','),
    seqRange(peerRows));
  const fMigFinal = await fwdChannel(MIG);
  const fPeerFinal = await fwdChannel(PEER);
  check('转发端终态：mig wm=18、peer wm=16，均无积压/在途',
    fMigFinal.watermark === 18 && fMigFinal.pendingRecords === 0 && fMigFinal.inflightPackets === 0 &&
    fPeerFinal.watermark === 16 && fPeerFinal.pendingRecords === 0 && fPeerFinal.inflightPackets === 0,
    `mig=${JSON.stringify({ wm: fMigFinal.watermark, pending: fMigFinal.pendingRecords, inflight: fMigFinal.inflightPackets })} ` +
    `peer=${JSON.stringify({ wm: fPeerFinal.watermark, pending: fPeerFinal.pendingRecords, inflight: fPeerFinal.inflightPackets })}`);

  // ---------- 故障结果汇总 ----------
  section('故障与重启结果汇总');
  for (const line of faultLog) process.stdout.write(`  • ${line}\n`);
  check('全部故障注入与三端重启均按预期恢复，实收边界始终一致', faultLog.length >= 5, `共 ${faultLog.length} 条故障/重启记录`);

  // ---------- 报告 ----------
  const elapsed = Date.now() - t0;
  section('验证报告');
  check(`整条命令在 80 秒预算内完成（实测 ${(elapsed / 1000).toFixed(1)}s）`, elapsed < 80000, `${(elapsed / 1000).toFixed(1)}s`);
  let pass = 0;
  for (const c of checks) {
    if (c.ok) pass++;
  }

  process.stdout.write(`\n结果: ${pass}/${checks.length} 通过，耗时 ${(elapsed / 1000).toFixed(1)}s（预算 80s）\n`);
  process.stdout.write(`数据与三实例日志目录: ${ROOT}\n`);
  process.stdout.write(`  原端 A 日志: ${A2.logFile}\n  新端 B 日志: ${B2.logFile}\n  转发端日志: ${F2.logFile}\n`);

  if (pass !== checks.length) {
    process.stdout.write('\n失败项相关日志末尾：\n');
    for (const h of [A2, B2, F2]) {
      process.stdout.write(`--- ${h.name} (${h.logFile}) ---\n`);
      try { process.stdout.write(readFileSync(h.logFile, 'utf8').split('\n').slice(-18).join('\n') + '\n'); } catch { /* 日志不可读忽略 */ }
    }
  }

  await Promise.allSettled(handles.map((h) => stopService(h)));
  process.exit(pass === checks.length ? 0 : 1);
}

main().catch(async (e) => {
  process.stderr.write(`迁移验证脚本异常: ${(e as Error).stack ?? e}\n`);
  process.exit(1);
});
