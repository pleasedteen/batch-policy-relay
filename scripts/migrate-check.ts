/**
 * 按通道迁移接收端 —— 一键核对（npm run verify:migrate）。
 *
 * 一条本地命令：在独立临时目录与动态端口上拉起 旧接收端 / 新接收端 / 转发端，
 * 用值班 CLI（src/cli migrate）驱动 4 个通道的迁移，注入三类重启与迟到包夹具，
 * 逐项核对原包键、序号边界、规格版本、负载归属、围栏拒绝与其他通道隔离，
 * 结束自动回收进程。目标 80 秒内跑完（依赖安装时间另计）。
 *
 * 场景：
 *  1 m1  完整迁移：v1/v2 历史复制 → 旧端围栏 → 原子交接（3 个在途包随窗口作废）
 *         → 新端按当前规格续投到 20 条；交接后迟到包在旧端全部 409；other 通道不断流
 *  2 m2  迁移中 SIGKILL 新接收端并重启：导入幂等续跑，m1 历史在重启后仍在
 *  3 m3  迁移中 SIGKILL 旧接收端并重启：围栏持久、最终复制续跑、迟到探针仍被拒
 *  4 m4  迁移中 SIGKILL 转发端并重启：迁移状态机从 SQLite 恢复并完成；CLI 轮询自动重连
 *  5 m5  复制窗口内持续向旧端写同一通道：旧端照常收包，窗口内新记录被完整复制核对
 *  6     全局终检：5 个迁移 done+verified、各端总数、路由归属、转发端无残留、80s 预算
 */
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { mkdtempSync, readFileSync } from 'node:fs';
import { spawn, type ChildProcess } from 'node:child_process';
import { httpCall } from '../src/common/http.ts';
import type { MigrationRow } from '../src/forwarder/migration.ts';
import {
  startService, startCustomService, stopService, crashService, waitHealthy,
  waitFor, sleep, freshDir, freePort, type ServiceHandle,
} from './harness.ts';

interface Check { name: string; ok: boolean; detail: string }
const checks: Check[] = [];
function check(name: string, ok: boolean, detail = ''): void {
  checks.push({ name, ok, detail });
}
function section(title: string): void {
  process.stdout.write(`\n━━━ ${title} ━━━\n`);
}

const ROOT = mkdtempSync(join(tmpdir(), 'relay-migrate-'));
const OLD = await freePort();
const NEW = await freePort();
const FWD = await freePort();
const PUB = await freePort();
const PORTS = { receiver: OLD, forwarder: FWD, publisher: PUB };
const ep = (p: number) => `127.0.0.1:${p}`;

const post = <T = any>(port: number, path: string, body?: unknown) =>
  httpCall<T>('POST', port, path, body ?? {}, 10000);
const get = <T = any>(port: number, path: string) => httpCall<T>('GET', port, path, undefined, 10000);

/**
 * 新接收端是同一 receiver 入口的第二个实例：必须给独立 DATA_DIR，
 * 否则两个进程会打开同一个 receiver.sqlite（服务端按 DATA_DIR/receiver/receiver.sqlite 落库）。
 */
function startNewReceiver(): ServiceHandle {
  return startCustomService({
    label: 'receiver-new', entryName: 'receiver', port: NEW,
    rootDataDir: ROOT, dataDirName: 'receiver-new', tickMs: 80,
    extraEnv: { RECEIVER_PORT: String(NEW), DATA_DIR: join(ROOT, 'receiver-new-root') },
  });
}

interface RecvStats {
  channels: { channel: string; watermark: number; accepted: number; bufferedPackets: number }[];
  totalAccepted: number;
}
interface FwdChannel {
  channel: string; specVersion: number; batchSize: number; watermark: number;
  pendingRecords: number; inflightPackets: number; supersededPackets: number; ackedPackets: number;
}

async function recvCount(port: number, channel: string): Promise<number> {
  const s = await get<RecvStats>(port, '/stats');
  return s.channels.find((c) => c.channel === channel)?.accepted ?? 0;
}
async function recvStats(port: number): Promise<RecvStats> {
  return get<RecvStats>(port, '/stats');
}
async function fwdChannel(channel: string): Promise<FwdChannel> {
  const s = await get<{ channels: FwdChannel[] }>(FWD, '/stats');
  const c = s.channels.find((x) => x.channel === channel);
  if (!c) throw new Error(`forwarder 无通道 ${channel}`);
  return c;
}
async function migrationsOf(channel: string): Promise<MigrationRow[]> {
  const r = await get<{ migrations: MigrationRow[] }>(FWD, `/migrations?channel=${encodeURIComponent(channel)}`);
  return r.migrations;
}
async function latestMigration(channel: string): Promise<MigrationRow> {
  const rows = await migrationsOf(channel);
  const m = rows.at(-1);
  if (!m) throw new Error(`通道 ${channel} 尚无迁移记录`);
  return m;
}
async function waitMigrationPhase(
  channel: string, phases: string[], timeoutMs = 12000, intervalMs = 25,
): Promise<MigrationRow> {
  let found: MigrationRow | undefined;
  await waitFor(
    `迁移 ${channel} 进入 ${phases.join('/')}`,
    async () => {
      const rows = await migrationsOf(channel).catch(() => []);
      const m = rows.at(-1);
      if (m && phases.includes(m.phase)) { found = m; return true; }
      return false;
    },
    timeoutMs, intervalMs,
  );
  return found!;
}
async function waitMigrationRow(channel: string, timeoutMs = 8000): Promise<MigrationRow> {
  await waitFor(`迁移记录 ${channel} 已创建`, async () => (await migrationsOf(channel).catch(() => [])).length > 0, timeoutMs, 25);
  return latestMigration(channel);
}

/** 直接用 fetch 打旧端 /packets，精确断言 409 + code（迟到包探针） */
async function probePacket(port: number, packet: unknown): Promise<{ status: number; body: any }> {
  const res = await fetch(`http://127.0.0.1:${port}/packets`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(packet),
  });
  let body: any = null;
  try { body = await res.json(); } catch { /* 非 JSON */ }
  return { status: res.status, body };
}

interface CliRun {
  proc: ChildProcess;
  done: Promise<{ code: number | null; stdout: string; stderr: string }>;
}
const cliChildren: ChildProcess[] = [];

/** 以值班 CLI 子进程方式驱动迁移（真实入口），输出带前缀透传到本命令日志 */
function runCliMigrate(args: string[], label: string): CliRun {
  const cliPath = join(process.cwd(), 'src', 'cli', 'index.ts');
  const proc = spawn(process.execPath, ['--import', 'tsx', cliPath, ...args], {
    cwd: process.cwd(),
    env: { ...process.env, FORWARDER_PORT: String(FWD), NODE_NO_WARNINGS: '1' },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  cliChildren.push(proc);
  let stdout = '';
  let stderr = '';
  proc.stdout.on('data', (d: Buffer) => {
    const s = d.toString();
    stdout += s;
    for (const line of s.split('\n')) {
      if (line.trim()) process.stdout.write(`  [cli:${label}] ${line}\n`);
    }
  });
  proc.stderr.on('data', (d: Buffer) => {
    const s = d.toString();
    stderr += s;
    process.stderr.write(`  [cli:${label}!] ${s}`);
  });
  const done = new Promise<{ code: number | null; stdout: string; stderr: string }>((resolve) => {
    proc.on('close', (code) => resolve({ code, stdout, stderr }));
  });
  return { proc, done };
}

async function awaitCli(run: CliRun, timeoutMs: number): Promise<{ code: number | null; stdout: string; stderr: string }> {
  const timer = new Promise<'timeout'>((resolve) => setTimeout(() => resolve('timeout'), timeoutMs));
  const winner = await Promise.race([run.done.then((r) => ({ kind: 'done' as const, r })), timer]);
  if (winner === 'timeout') {
    run.proc.kill('SIGKILL');
    return { code: null, stdout: '', stderr: `cli timed out after ${timeoutMs}ms` };
  }
  return winner.r;
}

async function main(): Promise<void> {
  const t0 = Date.now();
  process.stdout.write(`迁移验证数据目录: ${ROOT}\n动态端口: old-receiver=${OLD} new-receiver=${NEW} forwarder=${FWD}\n`);

  freshDir(ROOT);
  section('拉起 旧接收端 / 新接收端 / 转发端');
  let oldHandle: ServiceHandle = startService('receiver', PORTS, ROOT, 80);
  let fwdHandle: ServiceHandle = startService('forwarder', PORTS, ROOT, 80);
  let newHandle: ServiceHandle = startNewReceiver();
  await Promise.all([waitHealthy(oldHandle), waitHealthy(fwdHandle), waitHealthy(newHandle)]);
  process.stdout.write('三端均已就绪（新接收端为独立数据目录的第二实例）\n');

  // ============ 场景 1：m1 完整迁移 ============
  section('场景 1 m1：历史复制 + 旧端围栏 + 原子交接 + 四项核对 + 迟到包拒绝 + 其他通道不断流');
  await post(FWD, '/channels/register', { channel: 'm1', batchSize: 3 });
  await post(FWD, '/channels/m1/records/bulk', {
    payloads: Array.from({ length: 9 }, (_, i) => `h-${i + 1}`), clientKey: 'mig-check',
  });
  await waitFor('旧端 m1 收下 9 条 v1 历史', async () => (await recvCount(OLD, 'm1')) === 9, 15000);

  // 迁移前做一次规格切换：旧端历史里要同时留痕 v1 与 v2 的原包
  await post(FWD, '/channels/m1/spec', { batchSize: 2 });
  await post(FWD, '/channels/m1/records/bulk', { payloads: Array.from({ length: 4 }, (_, i) => `m-${i + 1}`) });
  await waitFor('旧端 m1 收下 13 条（v1×3 包 + v2×2 包）', async () => (await recvCount(OLD, 'm1')) === 13, 15000);
  const oldM1Packets = await get<{ packetKey: string; specVersion: number }[]>(OLD, '/packets?channel=m1');
  const preVersions = [...new Set(oldM1Packets.map((p) => p.specVersion))].sort((a, b) => a - b);
  check('迁移前旧端留痕包含 v1/v2 两种规格版本', preVersions.join(',') === '1,2', `versions=[${preVersions.join(',')}]`);

  // 非迁移通道 other：全程走旧端，验证隔离
  await post(FWD, '/channels/register', { channel: 'other', batchSize: 2 });
  await post(FWD, '/channels/other/records/bulk', { payloads: Array.from({ length: 6 }, (_, i) => `o-${i + 1}`) });
  await waitFor('other 旧端收下 6 条', async () => (await recvCount(OLD, 'other')) === 6, 15000);

  // 通道级黑洞：只卡住 m1 的投递，确定性制造 3 个在途包（规模 = 窗口内在途量）
  await post(FWD, '/debug/channel-blackhole', { channel: 'm1', on: true });
  await post(FWD, '/channels/m1/records/bulk', { payloads: Array.from({ length: 5 }, (_, i) => `f-${i + 1}`) });
  await waitFor('m1 在途包形成', async () => (await fwdChannel('m1')).inflightPackets >= 2, 8000);
  await post(FWD, '/channels/m1/flush', {}); // 尾部 1 条强制成包
  await waitFor('m1 恰有 3 个在途包覆盖 seq14-18', async () => (await fwdChannel('m1')).inflightPackets === 3, 8000);
  const inflightResp = await get<{ packets: any[] }>(FWD, '/channels/m1/inflight-packets');
  const inflightPackets = inflightResp.packets;
  check('停投工作量只随在途包规模：交接前 m1 在途=3', inflightPackets.length === 3,
    `n=${inflightPackets.length}, ranges=${inflightPackets.map((p) => `${p.firstSeq}-${p.lastSeq}`).join(',')}`);
  const lateProbes = inflightPackets.map((p) => ({
    packetKey: p.packetKey, channel: p.channel, specVersion: p.specVersion,
    firstSeq: p.firstSeq, lastSeq: p.lastSeq, seqs: p.seqs, records: p.records,
  }));

  // m1 故障期间 other 照常投递 4 条
  await post(FWD, '/channels/other/records/bulk', { payloads: Array.from({ length: 4 }, (_, i) => `o-${7 + i}`) });
  await waitFor('m1 通道故障不影响 other（旧端 10 条）', async () => (await recvCount(OLD, 'other')) === 10, 10000);

  // 通过值班 CLI 入口发起指定通道迁移
  const cli1 = runCliMigrate([
    'migrate', 'm1', '--to', ep(NEW), '--from', ep(OLD), '--wait-ms', '60000',
  ], 'm1');

  // 迁移全程转发端继续落盘（迁移中再写 m1 两条 + other 四条）
  await post(FWD, '/channels/m1/records/bulk', { payloads: ['live-1', 'live-2'] });
  await post(FWD, '/channels/other/records/bulk', { payloads: Array.from({ length: 4 }, (_, i) => `o-${11 + i}`) });

  // 交接点：phase=verifying 且 cutover_superseded=4。
  // 4 = 夹具制造的 3 个在途包（seq14-18）+ 迁移进行中落盘的 live-1/2 按当前 size=2
  // 立即凑出的 1 个整包（seq19-20）；停投 UPDATE 只触及窗口内这些行，与历史总量无关。
  const m1Cut = await waitMigrationPhase('m1', ['verifying', 'done'], 15000);
  check('交接事务一次性作废交接瞬间全部在途包（此处 4 个，规模只随在途窗口）即切换，不等旧 ACK',
    m1Cut.phase === 'verifying' && m1Cut.cutoverSuperseded === 4,
    `phase=${m1Cut.phase}, cutoverSuperseded=${m1Cut.cutoverSuperseded}`);

  // 放行 m1：新端按当前规格（v2,size=2）有序续投 + 迁移管理器自动核对
  await post(FWD, '/debug/channel-blackhole', { channel: 'm1', on: false });
  const exit1 = await awaitCli(cli1, 60000);
  check('值班 CLI migrate m1 成功退出（入口可用）', exit1.code === 0,
    `code=${exit1.code}${exit1.code !== 0 ? `, stderr=${exit1.stderr.slice(-400)}` : ''}`);

  const m1 = await latestMigration('m1');
  check('m1 迁移终态 done 且四项核对全部通过',
    m1.phase === 'done' && m1.verified === true && m1.verifyDetail?.allPassed === true,
    `phase=${m1.phase}, failed=${m1.verifyDetail?.failedChecks.join('|') ?? m1.error ?? '-'}`);
  for (const [name, ok] of Object.entries(m1.verifyDetail?.checks ?? {})) {
    check(`m1 核对项 ${name}`, ok, m1.verifyDetail?.checks[name] ? '' : '见迁移明细');
  }
  check('复制规模=旧端围栏时的 5 个原包 / 13 条记录，围栏水位=13',
    m1.copyPackets === 5 && m1.copyRecords === 13 && m1.sourceWatermark === 13,
    `packets=${m1.copyPackets}, records=${m1.copyRecords}, srcWm=${m1.sourceWatermark}`);
  check('核对保留了 v1/v2 规格版本留痕',
    (m1.verifyDetail?.source.specVersions.join(',') === '1,2')
    && (m1.verifyDetail?.target.specVersions ?? []).includes(2),
    `source=[${m1.verifyDetail?.source.specVersions.join(',')}], target=[${m1.verifyDetail?.target.specVersions.join(',')}]`);

  // 新端完整历史：13 条复制 + 7 条续投（seq14-20）= 20，连续不重
  await waitFor('新端 m1 收敛到 20 条', async () => (await recvCount(NEW, 'm1')) === 20, 20000);
  const newM1Dump = await get<Record<string, { seq: number; payload: string; packetKey: string }[]>>(
    NEW, '/dump?channel=m1&limit=100',
  );
  const newM1Rows = newM1Dump['m1'] ?? [];
  check('新端 m1 完整已收历史 20 条不丢不重不乱序',
    newM1Rows.length === 20 && new Set(newM1Rows.map((r) => r.seq)).size === 20
    && newM1Rows.every((r, i) => r.seq === i + 1),
    `rows=${newM1Rows.length}`);
  const newM1Packets = await get<{ packetKey: string; specVersion: number }[]>(NEW, '/packets?channel=m1');
  const newKeySet = new Set(newM1Packets.map((p) => p.packetKey));
  const historyKeys = oldM1Packets.map((p) => p.packetKey);
  check('新端完整保留迁移前旧端的 5 个原包键（键不重建）',
    historyKeys.length === 5 && historyKeys.every((k) => newKeySet.has(k)),
    `oldKeys=${historyKeys.length}, newPacketRows=${newM1Packets.length}`);
  check('交接时在途的 3 个旧键未被复制入账，其记录按当前规格重组为新键续投',
    lateProbes.every((p) => !newKeySet.has(p.packetKey)),
    `newSpecV2Packets=${newM1Packets.filter((p) => p.specVersion === 2).length}`);

  // 旧端围栏 + 交接后迟到包探针
  const oldM1Status = await get<any>(OLD, '/migrate/status?channel=m1');
  check('旧端 m1 围栏状态持久为 fenced 且绑定本次迁移键',
    oldM1Status.fenced === true && oldM1Status.migrationKey === m1.migrationKey,
    `fenced=${oldM1Status.fenced}, key=${oldM1Status.migrationKey}`);
  for (const p of lateProbes) {
    const probe = await probePacket(OLD, p);
    check(`交接后迟到包不能在旧端入账（${p.packetKey.slice(-10)}）`,
      probe.status === 409 && probe.body?.code === 'channel_fenced',
      `status=${probe.status}, code=${probe.body?.code ?? '-'}`);
  }
  const oldM1After = (await recvStats(OLD)).channels.find((c) => c.channel === 'm1');
  check('旧端 m1 入账数停在围栏边界 13（迟到探针被拒后无变化）',
    oldM1After?.accepted === 13 && oldM1After?.watermark === 13,
    `accepted=${oldM1After?.accepted}, watermark=${oldM1After?.watermark}`);

  // 其他通道全程不受影响
  await waitFor('other 在迁移期间持续投递到旧端至 14 条', async () => (await recvCount(OLD, 'other')) === 14, 15000);
  const newStatsAfterM1 = await recvStats(NEW);
  check('新端只承载被迁移通道，没有 other',
    !newStatsAfterM1.channels.some((c) => c.channel === 'other'),
    `newChannels=[${newStatsAfterM1.channels.map((c) => c.channel).join(',')}]`);
  const routesAfterM1 = await get<{ routes: Record<string, { port: number }> }>(FWD, '/routes');
  check('路由表：m1 指向新端端口，other 无路由行（回落旧端）',
    routesAfterM1.routes.m1?.port === NEW && routesAfterM1.routes.other === undefined,
    `m1=${routesAfterM1.routes.m1?.port}, other=${JSON.stringify(routesAfterM1.routes.other ?? 'default')}`);
  const otherFc = await fwdChannel('other');
  check('other 转发端投递收敛无残留', otherFc.pendingRecords === 0 && otherFc.inflightPackets === 0,
    `pending=${otherFc.pendingRecords}, inflight=${otherFc.inflightPackets}`);

  // ============ 场景 2：迁移中重启新接收端 ============
  section('场景 2 m2：迁移过程中 SIGKILL 新接收端，重启后基于原数据续跑');
  await post(FWD, '/channels/register', { channel: 'm2', batchSize: 2 });
  await post(FWD, '/channels/m2/records/bulk', { payloads: Array.from({ length: 6 }, (_, i) => `q-${i + 1}`) });
  await waitFor('旧端 m2 收下 6 条', async () => (await recvCount(OLD, 'm2')) === 6, 15000);
  const cli2 = runCliMigrate([
    'migrate', 'm2', '--to', ep(NEW), '--from', ep(OLD), '--wait-ms', '45000',
  ], 'm2');
  await waitMigrationRow('m2');
  await crashService(newHandle);
  process.stdout.write('  [夹具] 新接收端被 SIGKILL\n');
  newHandle = startNewReceiver();
  await waitHealthy(newHandle);
  process.stdout.write('  [夹具] 新接收端已用同一数据目录重启\n');
  const exit2 = await awaitCli(cli2, 50000);
  check('m2 CLI 在新端宕机/重启期间仍等待到迁移成功', exit2.code === 0,
    `code=${exit2.code}${exit2.code !== 0 ? `, stderr=${exit2.stderr.slice(-400)}` : ''}`);
  const m2 = await latestMigration('m2');
  check('m2 迁移 done+verified（导入幂等续跑）', m2.phase === 'done' && m2.verified === true && m2.verifyDetail?.allPassed === true,
    `phase=${m2.phase}, failed=${m2.verifyDetail?.failedChecks.join('|') ?? m2.error ?? '-'}`);
  await waitFor('新端 m2 历史 6 条齐全', async () => (await recvCount(NEW, 'm2')) === 6, 10000);
  check('新端重启后 m1 的 20 条历史与核对留痕仍在',
    (await recvStats(NEW)).channels.find((c) => c.channel === 'm1')?.accepted === 20,
    `m1 accepted=${(await recvStats(NEW)).channels.find((c) => c.channel === 'm1')?.accepted}`);

  // ============ 场景 3：迁移中重启旧接收端 ============
  section('场景 3 m3：迁移过程中 SIGKILL 旧接收端，围栏与复制都能恢复');
  await post(FWD, '/debug/migration/fixture', { phaseDelayMs: 250 });
  await post(FWD, '/channels/register', { channel: 'm3', batchSize: 3 });
  await post(FWD, '/channels/m3/records/bulk', { payloads: Array.from({ length: 7 }, (_, i) => `r-${i + 1}`) });
  await waitFor('旧端 m3 收下 6 条整包', async () => (await recvCount(OLD, 'm3')) === 6, 15000);
  await post(FWD, '/channels/m3/flush', {});
  await waitFor('旧端 m3 flush 后 7 条', async () => (await recvCount(OLD, 'm3')) === 7, 10000);
  const cli3 = runCliMigrate([
    'migrate', 'm3', '--to', ep(NEW), '--from', ep(OLD), '--wait-ms', '45000',
  ], 'm3');
  const m3Phase = await waitMigrationPhase('m3',
    ['fencing', 'final_copy', 'switching', 'verifying', 'done'], 12000, 20);
  process.stdout.write(`  [夹具] m3 处于 ${m3Phase.phase}，SIGKILL 旧接收端\n`);
  await crashService(oldHandle);
  oldHandle = startService('receiver', PORTS, ROOT, 80);
  await waitHealthy(oldHandle);
  process.stdout.write('  [夹具] 旧接收端已用同一数据目录重启\n');
  await post(FWD, '/debug/migration/fixture', { phaseDelayMs: 0 });
  const exit3 = await awaitCli(cli3, 50000);
  check('m3 CLI 在旧端宕机/重启期间仍迁移成功', exit3.code === 0,
    `code=${exit3.code}${exit3.code !== 0 ? `, stderr=${exit3.stderr.slice(-400)}` : ''}`);
  const m3 = await latestMigration('m3');
  check('m3 迁移 done+verified（围栏事务/最终复制可续）', m3.phase === 'done' && m3.verified === true && m3.verifyDetail?.allPassed === true,
    `phase=${m3.phase}, failed=${m3.verifyDetail?.failedChecks.join('|') ?? m3.error ?? '-'}`);
  await waitFor('新端 m3 历史 7 条齐全', async () => (await recvCount(NEW, 'm3')) === 7, 10000);
  const oldM1StatusAfterRestart = await get<any>(OLD, '/migrate/status?channel=m1');
  check('旧端重启后 m1 围栏仍然生效（围栏持久化）',
    oldM1StatusAfterRestart.fenced === true && oldM1StatusAfterRestart.migrationKey === m1.migrationKey,
    `fenced=${oldM1StatusAfterRestart.fenced}`);
  const oldM3Status = await get<any>(OLD, '/migrate/status?channel=m3');
  check('旧端重启后 m3 围栏绑定本次迁移键',
    oldM3Status.fenced === true && oldM3Status.migrationKey === m3.migrationKey,
    `key=${oldM3Status.migrationKey}`);
  const m3Probe = await probePacket(OLD, {
    packetKey: 'late-m3-after-restart', channel: 'm3', specVersion: 1,
    firstSeq: 8, lastSeq: 8, seqs: [8], records: [{ seq: 8, payload: 'late' }],
  });
  check('旧端重启后交接后的迟到包仍被 409 拒绝',
    m3Probe.status === 409 && m3Probe.body?.code === 'channel_fenced',
    `status=${m3Probe.status}, code=${m3Probe.body?.code ?? '-'}`);
  check('旧端 m3 入账仍停在 7 条', await (await recvCount(OLD, 'm3')) === 7, `accepted=${await recvCount(OLD, 'm3')}`);

  // ============ 场景 4：迁移中重启转发端 ============
  section('场景 4 m4：迁移过程中 SIGKILL 转发端，状态机从 SQLite 恢复');
  await post(FWD, '/debug/migration/fixture', { phaseDelayMs: 300 });
  await post(FWD, '/channels/register', { channel: 'm4', batchSize: 2 });
  await post(FWD, '/channels/m4/records/bulk', { payloads: Array.from({ length: 5 }, (_, i) => `s-${i + 1}`) });
  await waitFor('旧端 m4 收下 4 条整包', async () => (await recvCount(OLD, 'm4')) === 4, 15000);
  await post(FWD, '/channels/m4/flush', {});
  await waitFor('旧端 m4 flush 后 5 条', async () => (await recvCount(OLD, 'm4')) === 5, 10000);
  const cli4 = runCliMigrate([
    'migrate', 'm4', '--to', ep(NEW), '--from', ep(OLD), '--wait-ms', '45000',
  ], 'm4');
  await waitMigrationRow('m4');
  await sleep(120); // 管理器进入阶段延迟门，迁移确定未完成
  process.stdout.write('  [夹具] 转发端被 SIGKILL（迁移行留在 SQLite）\n');
  await crashService(fwdHandle);
  fwdHandle = startService('forwarder', PORTS, ROOT, 80);
  await waitHealthy(fwdHandle);
  process.stdout.write('  [夹具] 转发端已重启，迁移管理器应自动恢复 m4\n');
  const exit4 = await awaitCli(cli4, 55000);
  check('m4 CLI 在转发端重启期间轮询重连并等到成功', exit4.code === 0,
    `code=${exit4.code}${exit4.code !== 0 ? `, stderr=${exit4.stderr.slice(-500)}` : ''}`);
  const m4 = await latestMigration('m4');
  check('m4 迁移在转发端重启后 done+verified（基于原数据续跑）',
    m4.phase === 'done' && m4.verified === true && m4.verifyDetail?.allPassed === true,
    `phase=${m4.phase}, failed=${m4.verifyDetail?.failedChecks.join('|') ?? m4.error ?? '-'}`);
  await waitFor('新端 m4 历史 5 条齐全', async () => (await recvCount(NEW, 'm4')) === 5, 10000);
  // 转发端重启后路由与迁移记录仍在
  const routesAfterRestart = await get<{ routes: Record<string, { port: number }> }>(FWD, '/routes');
  check('转发端重启后 m1-m4 路由仍指向新端',
    ['m1', 'm2', 'm3', 'm4'].every((ch) => routesAfterRestart.routes[ch]?.port === NEW),
    `ports=${['m1', 'm2', 'm3', 'm4'].map((ch) => `${ch}:${routesAfterRestart.routes[ch]?.port ?? '-'}`).join(',')}`);

  // ============ 场景 5：复制窗口内旧端照常收包（迁移通道并发写入） ============
  section('场景 5 m5：历史复制期间旧端继续收包，围栏前的新记录被完整复制');
  await post(FWD, '/channels/register', { channel: 'm5', batchSize: 2 });
  await post(FWD, '/channels/m5/records/bulk', { payloads: Array.from({ length: 4 }, (_, i) => `w-${i + 1}`) });
  await waitFor('旧端 m5 先收下 4 条基线', async () => (await recvCount(OLD, 'm5')) === 4, 15000);
  // 拉开迁移驱动器每个阶段前的门延迟，确定性撑开“复制进行中”的窗口
  await post(FWD, '/debug/migration/fixture', { phaseDelayMs: 1500 });
  const cli5 = runCliMigrate([
    'migrate', 'm5', '--to', ep(NEW), '--from', ep(OLD), '--wait-ms', '60000',
  ], 'm5');
  await waitMigrationRow('m5');
  // 管理器尚在复制前的延迟门内：此刻向 m5 写 6 条，旧端必须照常收包、转发端照常落盘投递
  await post(FWD, '/channels/m5/records/bulk', { payloads: Array.from({ length: 6 }, (_, i) => `w-${5 + i}`) });
  await waitFor('复制窗口内旧端 m5 照常收到新增 6 条（共 10）',
    async () => (await recvCount(OLD, 'm5')) === 10, 15000);
  check('复制历史时旧端照常收包（迁移通道写入与复制互不阻塞）', true, 'old m5 accepted=10 during copy window');
  const exit5 = await awaitCli(cli5, 60000);
  check('m5 CLI 迁移成功', exit5.code === 0,
    `code=${exit5.code}${exit5.code !== 0 ? `, stderr=${exit5.stderr.slice(-400)}` : ''}`);
  const m5 = await latestMigration('m5');
  check('m5 done+verified，围栏边界=10 且核对覆盖窗口内新收记录',
    m5.phase === 'done' && m5.verified === true && m5.verifyDetail?.allPassed === true
      && m5.sourceWatermark === 10 && m5.verifyDetail?.source.watermark === 10
      && m5.verifyDetail?.target.watermark === 10,
    `phase=${m5.phase}, srcWm=${m5.sourceWatermark}, tgtWm=${m5.verifyDetail?.target.watermark}, `
      + `failed=${m5.verifyDetail?.failedChecks.join('|') ?? m5.error ?? '-'}`);
  await waitFor('新端 m5 最终 10 条齐全', async () => (await recvCount(NEW, 'm5')) === 10, 10000);
  await post(FWD, '/debug/migration/fixture', { phaseDelayMs: 0 });

  // ============ 场景 6：全局终检 ============
  section('场景 6 全局终检：接收包与记录总核对 + 80 秒预算');
  // 所有重启结束后，未迁移通道 other 仍能向旧端继续投递
  await post(FWD, '/channels/other/records/bulk', { payloads: ['o-15', 'o-16'] });
  await waitFor('other 最终 16 条全部到旧端', async () => (await recvCount(OLD, 'other')) === 16, 15000);

  const allMigs = (await get<{ migrations: MigrationRow[] }>(FWD, '/migrations')).migrations;
  check('迁移台账共 5 条且全部 done+verified',
    allMigs.length === 5 && allMigs.every((m) => m.phase === 'done' && m.verified === true),
    allMigs.map((m) => `${m.channel}:${m.phase}${m.verified ? '+v' : ''}`).join(','));

  const newFinal = await recvStats(NEW);
  const wantNew: Record<string, number> = { m1: 20, m2: 6, m3: 7, m4: 5, m5: 10 };
  for (const [ch, n] of Object.entries(wantNew)) {
    const got = newFinal.channels.find((c) => c.channel === ch)?.accepted ?? 0;
    check(`新端 ${ch} 接收总数 ${n}（完整历史 + 续投）`, got === n, `got=${got}`);
  }
  check('新端无缓冲缺口包', newFinal.channels.every((c) => c.bufferedPackets === 0),
    JSON.stringify(newFinal.channels.map((c) => ({ ch: c.channel, bp: c.bufferedPackets }))));

  const oldFinal = await recvStats(OLD);
  const wantOld: Record<string, number> = { m1: 13, m2: 6, m3: 7, m4: 5, m5: 10, other: 16 };
  for (const [ch, n] of Object.entries(wantOld)) {
    const got = oldFinal.channels.find((c) => c.channel === ch)?.accepted ?? 0;
    check(`旧端 ${ch} 入账数 ${n}（迁移通道冻结在交接边界，other 持续增长）`, got === n, `got=${got}`);
  }

  const fStats = await get<{ channels: FwdChannel[] }>(FWD, '/stats');
  check('转发端所有通道无未投递残留/在途包',
    fStats.channels.every((c) => c.pendingRecords === 0 && c.inflightPackets === 0),
    JSON.stringify(fStats.channels.map((c) => ({ ch: c.channel, pending: c.pendingRecords, inflight: c.inflightPackets }))));

  const elapsed = Date.now() - t0;
  check(`一条命令总耗时 ${(elapsed / 1000).toFixed(1)}s 在 80s 预算内`, elapsed < 80_000, `${(elapsed / 1000).toFixed(1)}s`);

  // ---------- 报告 ----------
  section('迁移核对报告');
  let pass = 0;
  for (const c of checks) {
    process.stdout.write(`${c.ok ? '  ✅' : '  ❌'} ${c.name}${c.detail ? `  (${c.detail})` : ''}\n`);
    if (c.ok) pass++;
  }
  process.stdout.write(`\n结果: ${pass}/${checks.length} 通过，耗时 ${(elapsed / 1000).toFixed(1)}s（预算 80s）\n`);
  process.stdout.write(`数据与日志目录: ${ROOT}\n`);
  if (pass !== checks.length) {
    process.stdout.write('\n失败项相关日志：\n');
    for (const h of [oldHandle, newHandle, fwdHandle]) {
      process.stdout.write(`--- ${h.name} (${h.logFile}) ---\n`);
      try {
        process.stdout.write(readTail(h.logFile, 20) + '\n');
      } catch { /* 日志不可读 */ }
    }
  }

  await Promise.allSettled([stopService(oldHandle), stopService(newHandle), stopService(fwdHandle)]);
  for (const p of cliChildren) if (p.exitCode === null) p.kill('SIGKILL');
  process.exit(pass === checks.length ? 0 : 1);
}

function readTail(file: string, lines: number): string {
  return readFileSync(file, 'utf8').split('\n').slice(-lines).join('\n');
}

main().catch(async (e) => {
  process.stderr.write(`迁移验证脚本异常: ${(e as Error).stack ?? e}\n`);
  process.exit(1);
});
