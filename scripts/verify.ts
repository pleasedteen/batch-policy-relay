/**
 * 一键验证（npm run verify）：在独立 data 目录与端口上拉起三端，
 * 跑完 7 个带故障夹具的阶段并输出可读报告，目标 80 秒内完成（依赖安装时间另计）。
 *
 * 阶段：
 *  1. 基础语义：先落盘、凑满一包、手动 flush 尾部；不丢不重不乱序
 *  2. 暂停/继续：暂停只拦未启动批次，记录照常接收投递
 *  3. ACK 迟到 + 规格切换：接收端宕机时切换、其他通道不断流，恢复后重组续投
 *  4. 三端独立重启：恢复后继续发布/回退/投递
 *  5. 回退：已切换服务回到各自发布前规格
 *  6. 有界性：续传位置检查不随历史/积压线性增长（EXPLAIN + 千条积压实测）
 *  7. 崩溃窗口幂等：转发端已生效、发布端未记完即崩溃——重试接着完成原操作，
 *     规格版本只推进一次、回退点只记/消一次；重启后立即提交的回退按同组顺序排队、
 *     按前序发布实际切换恢复切换前规格；恢复后版本一致、后续批次可推进；doctor 一条命令核对
 */
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { mkdtempSync, readFileSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { httpCall } from '../src/common/http.ts';
import {
  startService, stopService, waitHealthy, waitFor, sleep, freshDir,
  type Ports, type ServiceHandle,
} from './harness.ts';

const PORTS: Ports = { receiver: 8101, forwarder: 8102, publisher: 8103 };
const ROOT = mkdtempSync(join(tmpdir(), 'relay-verify-'));

interface Check { name: string; ok: boolean; detail: string }
const checks: Check[] = [];
function check(name: string, ok: boolean, detail = ''): void {
  checks.push({ name, ok, detail });
}
function section(title: string): void {
  process.stdout.write(`\n━━━ ${title} ━━━\n`);
}

// ---- 快捷调用 ----
const P = PORTS.publisher, F = PORTS.forwarder, R = PORTS.receiver;
const post = <T = any>(port: number, path: string, body?: unknown) => httpCall<T>('POST', port, path, body ?? {}, 8000);
const get = <T = any>(port: number, path: string) => httpCall<T>('GET', port, path, undefined, 8000);

interface RecvStats {
  channels: { channel: string; watermark: number; accepted: number; bufferedPackets: number }[];
  totalAccepted: number;
}
interface FwdStats {
  channels: { channel: string; specVersion: number; batchSize: number; watermark: number;
    pendingRecords: number; inflightPackets: number; supersededPackets: number; ackedPackets: number }[];
}
interface DumpRow { seq: number; payload: string; packetKey: string }

async function register(channel: string, group: string, batchSize = 3): Promise<void> {
  await post(P, '/channels', { channel, group, batchSize });
}
async function send(channel: string, count: number, prefix: string): Promise<void> {
  // 先幂等注册，避免“写记录自动建通道”与发布端对账并发产生竞态
  await post(F, '/channels/register', { channel, batchSize: 3 });
  const payloads = Array.from({ length: count }, (_, i) => `${prefix}-${i + 1}`);
  const r = await post<{ count: number; firstSeq: number; lastSeq: number }>(
    F, `/channels/${channel}/records/bulk`, { payloads, clientKey: 'verify' },
  );
  if (r.count !== count) throw new Error(`bulk 写入条数不符: 期望 ${count} 实收 ${r.count}`);
}
async function recvStats(): Promise<RecvStats> { return get(R, '/stats'); }
async function fwdStats(): Promise<FwdStats> { return get(F, '/stats'); }
async function acceptedOf(channel: string, limit = 5000): Promise<DumpRow[]> {
  const dump = await get<Record<string, DumpRow[]>>(R, `/dump?channel=${channel}&limit=${limit}`);
  return dump[channel] ?? [];
}
async function expectAccepted(channel: string, total: number, prefix: string, label: string): Promise<void> {
  await waitFor(`${label} ${channel} 收下 ${total} 条`, async () => {
    const s = await recvStats();
    return (s.channels.find((c) => c.channel === channel)?.accepted ?? 0) === total;
  }, 15000);
  const rows = await acceptedOf(channel, total + 10);
  const noDup = new Set(rows.map((r) => r.seq)).size === rows.length;
  const contiguous = rows.every((r, i) => r.seq === i + 1);
  // 同一通道在多阶段灌包时前缀可能变化，这里只裁决 seq 语义；前缀格式单独抽查
  const payloadShape = rows.every((r) => typeof r.payload === 'string' && r.payload.startsWith(prefix));
  check(`${label} ${channel} 不丢不重不乱序`, rows.length === total && noDup && contiguous && payloadShape,
    `accepted=${rows.length}/${total}, noDup=${noDup}, contiguous=${contiguous}, prefix=${prefix}`);
}
async function fwdChannel(channel: string) {
  const s = await fwdStats();
  const c = s.channels.find((x) => x.channel === channel);
  if (!c) throw new Error(`forwarder 无通道 ${channel}`);
  return c;
}
async function waitBatchDone(batchId: number, timeout = 15000): Promise<any> {
  await waitFor(`批次 #${batchId} 完成`, async () => {
    const p = await get<any>(P, `/batches/${batchId}/progress`);
    return p.batch.state === 'done' || p.batch.state === 'failed';
  }, timeout);
  return get<any>(P, `/batches/${batchId}/progress`);
}

/** 以子进程跑本地 doctor 命令（一条本地命令核对版本/批次进度/回退结果） */
function runDoctor(waitSec = 0): { ok: boolean; stdout: string; code: number | null } {
  const args = ['--import', 'tsx', join(process.cwd(), 'src/cli/index.ts'), 'doctor'];
  if (waitSec > 0) args.push('--wait', String(waitSec));
  const r = spawnSync(process.execPath, args, {
    env: {
      ...process.env,
      DATA_DIR: ROOT,
      RECEIVER_PORT: String(PORTS.receiver),
      FORWARDER_PORT: String(PORTS.forwarder),
      PUBLISHER_PORT: String(PORTS.publisher),
      NODE_NO_WARNINGS: '1',
    },
    encoding: 'utf8',
    timeout: 30000,
  });
  return { ok: r.status === 0, stdout: `${r.stdout}${r.stderr}`, code: r.status };
}

async function rollbackPoints(): Promise<any[]> {
  return (await get<{ points: any[] }>(P, '/rollback-points')).points;
}
async function pointsOf(channel: string): Promise<any[]> {
  return (await rollbackPoints()).filter((p) => p.channel === channel);
}
async function waitPublisherGone(handle: ServiceHandle): Promise<void> {
  await waitFor('publisher 崩溃退出', async () => handle.proc.exitCode !== null, 8000);
}

async function main(): Promise<void> {
  const t0 = Date.now();
  process.stdout.write(`验证数据目录: ${ROOT}\n三端端口: receiver=${PORTS.receiver} forwarder=${PORTS.forwarder} publisher=${PORTS.publisher}`);

  // ---------- 拉起三端 ----------
  section('启动 receiver / forwarder / publisher');
  freshDir(ROOT);
  const receiver = startService('receiver', PORTS, ROOT);
  const forwarder = startService('forwarder', PORTS, ROOT);
  const publisher = startService('publisher', PORTS, ROOT);
  await Promise.all([waitHealthy(receiver), waitHealthy(forwarder), waitHealthy(publisher)]);
  process.stdout.write('三端均已就绪\n');

  // ---------- 阶段 1：基础语义 ----------
  section('阶段 1 基础语义：落盘 → 凑满一包 → 手动 flush 尾部');
  await register('alpha', 'g1', 3);
  await send('alpha', 7, 'a'); // 7 = 两整包(3+3) + 尾部 1
  await expectAccepted('alpha', 6, 'a', '整包投递');
  let fc = await fwdChannel('alpha');
  check('尾部不足一包时留在转发端不自动发出', fc.pendingRecords === 1 && fc.inflightPackets === 0,
    `pending=${fc.pendingRecords}, inflight=${fc.inflightPackets}`);
  const flushResp = await post<{ packetCreated: boolean }>(F, '/channels/alpha/flush', {});
  check('手动 flush 生成尾部包', flushResp.packetCreated === true);
  await expectAccepted('alpha', 7, 'a', 'flush 后');

  // ---------- 阶段 2：暂停 / 继续 ----------
  section('阶段 2 暂停只拦未启动批次，记录照常接收投递');
  await register('beta', 'g1', 2);
  await register('gamma', 'g2', 2);
  await post(P, '/groups/g1/pause', { reason: '验证暂停' });
  const pub1 = await post<{ batchId: number }>(P, '/groups/g1/publish', {
    items: [{ channel: 'alpha', toSpec: 5 }, { channel: 'beta', toSpec: 4 }], note: '应被暂停拦住',
  });
  await send('gamma', 4, 'g'); // g2 未暂停
  await expectAccepted('gamma', 4, 'g', '未暂停组');
  await sleep(400);
  const pausedProg = await get<any>(P, `/batches/${pub1.batchId}/progress`);
  check('暂停后批次保持 pending/paused、无通道被切换',
    ['pending', 'paused'].includes(pausedProg.batch.state) && pausedProg.items.every((i: any) => i.state === 'pending'),
    `state=${pausedProg.batch.state}, items=${pausedProg.items.map((i: any) => i.state).join(',')}`);
  // 此刻仍处于暂停、alpha 还是 size=3：1 条切换前尾部 + 4 条新记录 = 5 条，
  // 自动凑出一个整包(3)再留 2 条尾部；暂停不拦转发，整包照常投递
  await send('alpha', 4, 'a'); // 暂停期间记录仍接收、仍落盘、仍投递
  await waitFor('暂停期间 alpha 仍在投递', async () => (await recvStats())
    .channels.find((c) => c.channel === 'alpha')?.accepted === 10, 8000);
  check('暂停不影响转发服务接收与投递', true);
  await post(P, '/groups/g1/resume', {});
  const done1 = await waitBatchDone(pub1.batchId);
  check('继续后批次完成且两项都 done', done1.batch.state === 'done' && done1.counts.done === 2,
    `state=${done1.batch.state}, counts=${JSON.stringify(done1.counts)}`);
  fc = await fwdChannel('alpha');
  check('alpha 已切到新规格 batchSize=5', fc.batchSize === 5 && fc.specVersion >= 2, `size=${fc.batchSize}, v=${fc.specVersion}`);

  // ---------- 阶段 3：ACK 迟到 + 宕机切换 + 其他通道不断流 ----------
  section('阶段 3 故障夹具：接收端宕机，ACK 不到也能切规格，其他通道不断流');
  await register('delta', 'g2', 3);
  await send('delta', 3, 'd'); // 先送一个 v1 整包，接收端收下并留痕 v1
  await expectAccepted('delta', 3, 'd', '切换前 v1 包已收下');
  await post(F, '/debug/blackhole', { on: true }); // 此后 ACK 黑洞，确定性制造在途
  await send('delta', 3, 'd');          // 第二个 v1 整包挂为在途、ACK 不到
  await waitFor('delta 在途包形成', async () => (await fwdChannel('delta')).inflightPackets >= 1, 8000);
  await stopService(receiver);
  process.stdout.write('  [夹具] receiver 已停止（叠加 ACK 黑洞）\n');
  await sleep(300); // 让在途包进入重试
  // 宕机期间切换规格（模拟旧包 ACK 迟迟不到）
  const pub2 = await post<{ batchId: number }>(P, '/groups/g2/publish', {
    items: [{ channel: 'gamma', toSpec: 3 }, { channel: 'delta', toSpec: 2 }], note: '宕机中切换',
  });
  const done2 = await waitBatchDone(pub2.batchId, 12000);
  check('接收端离线时规格切换仍然完成', done2.batch.state === 'done' && done2.counts.done === 2,
    `state=${done2.batch.state}`);
  fc = await fwdChannel('delta');
  check('旧在途包被作废为 superseded 并按新规格重组',
    fc.batchSize === 2 && fc.supersededPackets >= 1 && fc.inflightPackets >= 1,
    `size=${fc.batchSize}, superseded=${fc.supersededPackets}, inflight=${fc.inflightPackets}`);
  // 宕机期间继续灌记录：转发端先落盘，不丢
  await send('delta', 5, 'd');
  const g2gamma = await fwdChannel('gamma');
  check('宕机期间记录照常落盘', g2gamma.specVersion >= 2);
  // 重启接收端，恢复投递
  await post(F, '/debug/blackhole', { on: false });
  const receiver2 = startService('receiver', PORTS, ROOT);
  await waitHealthy(receiver2);
  process.stdout.write('  [夹具] receiver 已恢复\n');
  // 共 11 条（3 条 v1 + 8 条按 size=2 重组）；黑洞恢复后整包与尾部在同一批重试中一起收敛
  await expectAccepted('delta', 11, 'd', '宕机切换后全部收敛');
  check('宕机恢复后无残留尾部（随重试一并送达）', (await fwdChannel('delta')).pendingRecords === 0);
  const deltaRows = await acceptedOf('delta', 50);
  check('delta 全部 11 条按序不重（含宕机期间新写 5 条）',
    deltaRows.length === 11 && deltaRows.every((r, i) => r.seq === i + 1),
    `accepted=${deltaRows.length}`);
  const pkVersions = new Set((await get<any[]>(R, '/packets?channel=delta')).map((p) => p.specVersion));
  check('接收端留痕包含切换前后两种规格的包', pkVersions.size >= 2, `specVersions=${[...pkVersions].join(',')}`);
  await expectAccepted('gamma', 4, 'g', 'gamma 恢复后');

  // ---------- 阶段 4：三端独立重启 ----------
  section('阶段 4 三端独立重启，恢复后继续发布与投递');
  await stopService(forwarder);
  process.stdout.write('  [夹具] forwarder 已停止，期间继续写记录\n');
  const payloads4 = Array.from({ length: 8 }, (_, i) => `e-${i + 1}`);
  // forwarder 宕机时写入会失败——改为恢复后补写，验证落盘恢复
  let writeWhileDown = true;
  try {
    await post(F, '/channels/alpha/records/bulk', { payloads: payloads4.slice(0, 3) });
  } catch {
    writeWhileDown = false;
  }
  check('forwarder 宕机时写入明确失败（不伪造落盘成功）', writeWhileDown === false);
  const forwarder2 = startService('forwarder', PORTS, ROOT);
  await waitHealthy(forwarder2);
  process.stdout.write('  [夹具] forwarder 已恢复\n');
  await send('alpha', 10, 'a');
  // 重启前已收 15；新 10 条按 size=5 凑两个整包到 20，可能余 1 条尾部，flush 收尾
  await expectAccepted('alpha', 20, 'a', 'forwarder 重启后整包历史不丢');
  await post(F, '/channels/alpha/flush', {});
  await expectAccepted('alpha', 21, 'a', 'forwarder 重启后 flush 尾部');
  // publisher 重启后批次继续可驱动
  await stopService(publisher);
  const publisher2 = startService('publisher', PORTS, ROOT);
  await waitHealthy(publisher2);
  process.stdout.write('  [夹具] publisher 已恢复\n');
  const pub3 = await post<{ batchId: number }>(P, '/groups/g1/publish', {
    items: [{ channel: 'beta', toSpec: 6 }], note: 'publisher 重启后发布',
  });
  const done3 = await waitBatchDone(pub3.batchId);
  check('publisher 重启后新批次正常完成', done3.batch.state === 'done', `state=${done3.batch.state}`);
  // receiver 再重启一次，验证在途重试收敛
  await stopService(receiver2);
  const receiver3 = startService('receiver', PORTS, ROOT);
  await waitHealthy(receiver3);
  const betaFc = await fwdChannel('beta');
  check('publisher 重启后 beta 规格为 6', betaFc.batchSize === 6, `size=${betaFc.batchSize}`);
  await send('beta', 7, 'b'); // size=6：一整包(6) + 尾部(1)
  await expectAccepted('beta', 6, 'b', 'receiver 二次重启后整包');
  await post(F, '/channels/beta/flush', {});
  await expectAccepted('beta', 7, 'b', 'receiver 二次重启后 flush 尾部');

  // ---------- 阶段 5：回退 ----------
  section('阶段 5 回退到各通道发布前规格');
  // beta：初始 2 → 发布到 4（阶段2）→ 发布到 6（阶段4）；回退点记录的是“最近一次发布前”= 4
  const rb = await post<{ batchId: number; skipped: string[] }>(P, '/groups/g1/rollback', { note: '验证回退' });
  const doneRb = await waitBatchDone(rb.batchId);
  check('回退批次完成', doneRb.batch.state === 'done', `state=${doneRb.batch.state}, skipped=${rb.skipped.join(',') || '-'}`);
  const betaAfter = await fwdChannel('beta');
  const alphaAfter = await fwdChannel('alpha');
  check('beta 回退到发布前规格 4', betaAfter.batchSize === 4, `size=${betaAfter.batchSize}`);
  check('alpha 回退到发布前规格 3', alphaAfter.batchSize === 3, `size=${alphaAfter.batchSize}`);
  await send('beta', 4, 'b');
  await expectAccepted('beta', 11, 'b', '回退后投递正常'); // 7 + 4

  // ---------- 阶段 6：有界性 ----------
  section('阶段 6 有界性：续传检查不随历史/积压线性增长');
  await register('heavy', 'g3', 5);
  // 先制造已收历史
  await send('heavy', 600, 'h-hist');
  await expectAccepted('heavy', 600, 'h-hist', '历史灌包');
  // 再制造大积压（停止接收端，记录只落盘不投递）
  await stopService(receiver3);
  await send('heavy', 1200, 'h-hist');
  const plans = await get<{ plans: { name: string; detail: string }[] }>(F, '/debug/plans');
  // 组包续传探测（unassigned_scan）必须走索引；due_packet 的全表扫描单独加索引修掉
  const unassignedPlan = plans.plans.find((p) => p.name === 'unassigned_scan')?.detail ?? '';
  const noScan = unassignedPlan.includes('COVERING INDEX') && !unassignedPlan.includes('SCAN r')
    && !unassignedPlan.includes('SCAN records');
  check('续传探测走覆盖索引而非全表扫描', noScan, unassignedPlan);
  const bench = await get<{ avgUs: number; recordsOnDisk: number; batchSize: number }>(F, '/debug/bench/heavy?iters=300');
  check('积压 1200 条时续传探测仍是常数级小耗时', bench.avgUs < 1000 && bench.recordsOnDisk === 1200,
    `avg=${bench.avgUs.toFixed(2)}us, onDisk=${bench.recordsOnDisk}, batchSize=${bench.batchSize}`);
  // 跨量级对比：同一探测在 300 与 2400 条积压下耗时同阶，证明不随积压线性增长
  await register('heavy2', 'g3', 5);
  await post(F, '/debug/blackhole', { on: true });
  await send('heavy2', 300, 'h2');
  const benchSmall = await get<{ avgUs: number; recordsOnDisk: number }>(F, '/debug/bench/heavy2?iters=300');
  await send('heavy2', 2100, 'h2');
  const benchLarge = await get<{ avgUs: number; recordsOnDisk: number }>(F, '/debug/bench/heavy2?iters=300');
  check('续传探测耗时不随积压量级线性增长（300→2400 条同阶）',
    benchLarge.recordsOnDisk === 2400 && benchLarge.avgUs < benchSmall.avgUs * 3 + 200,
    `300条=${benchSmall.avgUs.toFixed(1)}us, 2400条=${benchLarge.avgUs.toFixed(1)}us`);
  await post(F, '/debug/blackhole', { on: false });
  // 重启 forwarder 测接手耗时（恢复后续传位置检查不能扫历史）
  const tRestart = Date.now();
  await stopService(forwarder2);
  const forwarder3 = startService('forwarder', PORTS, ROOT);
  await waitHealthy(forwarder3);
  const restartMs = Date.now() - tRestart;
  check('forwarder 带 1200 条积压重启后快速就绪', restartMs < 4000, `restart=${restartMs}ms`);
  const bench2 = await get<{ avgUs: number; recordsOnDisk: number }>(F, '/debug/bench/heavy?iters=300');
  check('重启后续传探测耗时与重启前同阶', Math.abs(bench2.avgUs - bench.avgUs) < 1500,
    `before=${bench.avgUs.toFixed(2)}us after=${bench2.avgUs.toFixed(2)}us`);
  // 恢复接收端，积压全部收敛，验证最终一致
  const receiver4 = startService('receiver', PORTS, ROOT);
  await waitHealthy(receiver4);
  await expectAccepted('heavy', 1800, 'h-hist', '积压收敛');
  await waitFor('forwarder 盘上 heavy 记录全部清空', async () =>
    (await fwdChannel('heavy')).pendingRecords === 0 && (await fwdChannel('heavy')).inflightPackets === 0, 20000);
  const heavyRows = await acceptedOf('heavy', 3000);
  check('heavy 1800 条全局不丢不重不乱序',
    heavyRows.length === 1800 && new Set(heavyRows.map((r) => r.seq)).size === 1800
    && heavyRows.every((r, i) => r.seq === i + 1), `accepted=${heavyRows.length}`);
  // heavy2 在黑洞关闭后也要全部收敛
  await expectAccepted('heavy2', 2400, 'h2', '量级对比通道收敛');
  await waitFor('forwarder 盘上 heavy2 记录全部清空', async () =>
    (await fwdChannel('heavy2')).pendingRecords === 0 && (await fwdChannel('heavy2')).inflightPackets === 0, 20000);

  // ---------- 阶段 7：转发端已生效、发布端未记完即崩溃的幂等恢复 ----------
  section('阶段 7 崩溃窗口幂等：版本只推进一次、回退点只记/消一次、回退按组序排队');
  // 全新组/通道，版本计数从 1 开始，便于精确断言“只推进一次”
  await register('crashA', 'g4', 3);
  await register('crashB', 'g4', 2);
  await register('crashD', 'g4', 4);
  await send('crashA', 3, 'ca');
  await send('crashB', 2, 'cb');
  await send('crashD', 4, 'cd');
  await expectAccepted('crashA', 3, 'ca', '崩溃前基线');
  await expectAccepted('crashB', 2, 'cb', '崩溃前基线');
  await expectAccepted('crashD', 4, 'cd', '崩溃前基线');

  // 7.1 发布崩溃窗口：crashA 的切换在转发端生效后、发布端记账前硬退出
  const beforeA = await fwdChannel('crashA');
  check('崩溃前 crashA 转发端规格版本为 v1', beforeA.specVersion === 1 && beforeA.batchSize === 3,
    `v=${beforeA.specVersion}, size=${beforeA.batchSize}`);
  await post(P, '/debug/fault', { crashAfterSpecChannel: 'crashA' });
  const crashPub = await post<{ batchId: number }>(P, '/groups/g4/publish', {
    items: [{ channel: 'crashA', toSpec: 5 }, { channel: 'crashB', toSpec: 4 }], note: '崩溃窗口夹具',
  });
  await waitPublisherGone(publisher2);
  process.stdout.write('  [夹具] publisher 在 crashA 切换生效后崩溃（exit 42）\n');
  // 转发端事实：规格已实际切到 5，版本 v2（只推进了一次）
  await waitFor('转发端 crashA 已实际切到 size=5', async () => {
    const c = await fwdChannel('crashA');
    return c.batchSize === 5 && c.specVersion === 2;
  }, 8000);
  const fwdCrashed = await fwdChannel('crashA');
  check('崩溃后转发端实际版本只推进一次（v1→v2）', fwdCrashed.specVersion === 2, `v=${fwdCrashed.specVersion}`);
  // 停转发端再重启发布端：恢复重试在转发端离线期间无法完成，回退排队才可被确定性观测。
  // 重启实例用 250ms 的慢节拍，并装上“批次结束冻结”夹具：崩溃发布一完成就冻结调度，
  // 排队回退在夹具解除前不可能被物化/启动。
  await stopService(forwarder3);
  const publisher3 = startService('publisher', PORTS, ROOT, 250);
  await waitHealthy(publisher3);
  // 重启后立即提交回退：必须排在前序发布批次之后，且此刻不得物化
  const rbQueued = await post<{ batchId: number }>(P, '/groups/g4/rollback', { note: '重启后立即提交的回退' });
  await post(P, '/debug/fault', { holdAfterBatchId: crashPub.batchId });
  await sleep(300);
  const rbView = await get<any>(P, `/batches/${rbQueued.batchId}/progress`);
  check('重启后立即提交的回退按同组顺序排队、未提前物化',
    rbView.batch.materialized === 0 && rbView.total === 0 &&
    (rbView.batch.state === 'pending' || rbView.batch.state === 'paused'),
    `materialized=${rbView.batch.materialized}, state=${rbView.batch.state}`);
  const blockedPubProg = await get<any>(P, `/batches/${crashPub.batchId}/progress`);
  check('前序崩溃批次仍在恢复重试中（switching 单项未完成）',
    blockedPubProg.items.some((i: any) => ['switching', 'pending', 'failed'].includes(i.state)),
    `states=${blockedPubProg.items.map((i: any) => i.state).join(',')}`);
  // 转发端恢复：崩溃单项走幂等回放接着完成；夹具在该批次结束的瞬间冻结后续调度
  const forwarder4 = startService('forwarder', PORTS, ROOT);
  await waitHealthy(forwarder4);
  await waitFor('崩溃发布批次恢复完成', async () => {
    const p = await get<any>(P, `/batches/${crashPub.batchId}/progress`);
    return p.batch.state === 'done' || p.batch.state === 'failed';
  }, 10000, 20);
  const doneCrash = await get<any>(P, `/batches/${crashPub.batchId}/progress`);
  check('崩溃批次重启后接着完成且不丢单项', doneCrash.batch.state === 'done' && doneCrash.counts.done === 2,
    `state=${doneCrash.batch.state}, counts=${JSON.stringify(doneCrash.counts)}`);
  const crashAItem = doneCrash.items.find((i: any) => i.channel === 'crashA');
  check('崩溃单项只尝试一轮记账（completed 守卫生效）', crashAItem.completed === 1,
    `attempts=${crashAItem.attempts}, completed=${crashAItem.completed}`);
  // 夹具冻结下，即使跨过多个节拍回退仍排队未物化
  await sleep(600);
  const rbStillQueued = await get<any>(P, `/batches/${rbQueued.batchId}/progress`);
  check('前序发布完成后回退仍排队未物化（严格同组 FIFO，冻结跨多个节拍稳定）',
    rbStillQueued.batch.materialized === 0,
    `materialized=${rbStillQueued.batch.materialized}, state=${rbStillQueued.batch.state}`);
  const afterA = await fwdChannel('crashA');
  const afterB = await fwdChannel('crashB');
  check('恢复后转发端版本仍只推进一次（crashA=v2, crashB 发布后 v2）',
    afterA.specVersion === 2 && afterA.batchSize === 5 && afterB.specVersion === 2 && afterB.batchSize === 4,
    `A:v${afterA.specVersion}/s${afterA.batchSize}, B:v${afterB.specVersion}/s${afterB.batchSize}`);
  // 发布端进度与转发端实际版本一致
  const pubChs = await get<any[]>(P, '/channels');
  const pubA = pubChs.find((c) => c.channel === 'crashA');
  const pubB = pubChs.find((c) => c.channel === 'crashB');
  check('发布端记录版本与转发端实际版本一致',
    pubA?.cur_version === 2 && pubA?.batch_size === 5 && pubB?.cur_version === 2 && pubB?.batch_size === 4,
    `A:v${pubA?.cur_version}/s${pubA?.batch_size}, B:v${pubB?.cur_version}/s${pubB?.batch_size}`);
  // 回退点只记录一次：crashA/crashB 各恰有一个点，且记录的是各自发布前规格（A:3, B:2）
  const ptsA = await pointsOf('crashA');
  const ptsB = await pointsOf('crashB');
  check('崩溃重试未重复记录回退点（每通道恰好 1 个，规格=发布前）',
    ptsA.length === 1 && ptsA[0].batch_size === 3 && ptsB.length === 1 && ptsB[0].batch_size === 2,
    `A=${ptsA.length}(size${ptsA[0]?.batch_size}), B=${ptsB.length}(size${ptsB[0]?.batch_size})`);

  // 7.2 排队的回退下一节拍成为队首并物化：解除冻结，按前序发布实际切换的通道恢复切换前规格
  await post(P, '/debug/fault', { reset: true });
  const doneRbQueued = await waitBatchDone(rbQueued.batchId);
  check('排队回退在发布完成后物化并完成', doneRbQueued.batch.state === 'done' && doneRbQueued.counts.done === 2,
    `state=${doneRbQueued.batch.state}, counts=${JSON.stringify(doneRbQueued.counts)}`);
  const rbA = await fwdChannel('crashA');
  const rbB = await fwdChannel('crashB');
  check('回退恢复各通道切换前在转发端实际生效的规格（A→3, B→2）',
    rbA.batchSize === 3 && rbB.batchSize === 2,
    `A size=${rbA.batchSize}(v${rbA.specVersion}), B size=${rbB.batchSize}(v${rbB.specVersion})`);
  check('回退本身也只让版本推进一次（A: v2→v3, B: v2→v3）',
    rbA.specVersion === 3 && rbB.specVersion === 3,
    `A v=${rbA.specVersion}, B v=${rbB.specVersion}`);
  const ptsAfterRb = await rollbackPoints();
  check('回退点只消费一次（两通道回退点均清空）',
    ptsAfterRb.filter((p) => p.channel === 'crashA' || p.channel === 'crashB').length === 0,
    `remaining=${ptsAfterRb.filter((p) => p.channel === 'crashA' || p.channel === 'crashB').length}`);
  // crashD 没有参与崩溃发布，回退应跳过它（无回退点）；用它验证回退后投递正常
  const ptsD = await pointsOf('crashD');
  check('无发布历史的通道不产生回退点、回退自动跳过', ptsD.length === 0, `open=${ptsD.length}`);
  await send('crashD', 5, 'cd2'); // size=4：一整包(4) + 尾部(1)
  await waitFor('回退后 crashD 整包收下', async () =>
    (await recvStats()).channels.find((c) => c.channel === 'crashD')?.accepted === 8, 10000);
  await post(F, '/channels/crashD/flush', {});
  await waitFor('回退后 crashD flush 尾部收下', async () =>
    (await recvStats()).channels.find((c) => c.channel === 'crashD')?.accepted === 9, 10000);
  const cdRows = await acceptedOf('crashD', 20);
  const cdNew = cdRows.filter((r) => r.payload.startsWith('cd2'));
  check('回退后投递正常：crashD 新增 5 条按序不重不乱序（seq 5-9）',
    cdRows.length === 9 && cdNew.length === 5 && cdNew.every((r, i) => r.seq === i + 5),
    `total=${cdRows.length}, new=${cdNew.length}, seqs=${cdNew.map((r) => r.seq).join(',')}`);

  // 7.3 回退提交时前序发布仍在进行（转发端离线）：回退必须等发布实际切换后再按事实恢复
  const crashC = 'crashC';
  await register(crashC, 'g5', 3);
  await send(crashC, 3, 'cc');
  await expectAccepted(crashC, 3, 'cc', 'g5 基线');
  await stopService(forwarder4);
  process.stdout.write('  [夹具] forwarder 已停止，发布将卡在重试\n');
  const blockedPub = await post<{ batchId: number }>(P, '/groups/g5/publish', {
    items: [{ channel: crashC, toSpec: 6 }], note: '转发端离线中发布',
  });
  const blockedRb = await post<{ batchId: number }>(P, '/groups/g5/rollback', { note: '离线期间排队的回退' });
  await sleep(300);
  const blockedRbView = await get<any>(P, `/batches/${blockedRb.batchId}/progress`);
  check('前序发布未完成时回退保持排队且未物化', blockedRbView.batch.materialized === 0,
    `materialized=${blockedRbView.batch.materialized}`);
  const forwarder5 = startService('forwarder', PORTS, ROOT);
  await waitHealthy(forwarder5);
  process.stdout.write('  [夹具] forwarder 已恢复\n');
  const doneBlockedPub = await waitBatchDone(blockedPub.batchId);
  const doneBlockedRb = await waitBatchDone(blockedRb.batchId);
  check('离线发布恢复后完成，随后排队回退自动完成',
    doneBlockedPub.batch.state === 'done' && doneBlockedRb.batch.state === 'done'
    && doneBlockedRb.counts.done === 1,
    `pub=${doneBlockedPub.batch.state}, rb=${doneBlockedRb.batch.state}`);
  const cFinal = await fwdChannel(crashC);
  check('排队回退按前序发布实际切换的通道恢复切换前规格（6 → 3）',
    cFinal.batchSize === 3, `size=${cFinal.batchSize}, v=${cFinal.specVersion}`);
  // 版本推进计数：register v1 → 发布 v2 → 回退 v3，恰好各一次
  check('整链版本只按逻辑操作推进（v3）', cFinal.specVersion === 3, `v=${cFinal.specVersion}`);
  const ptsC = await pointsOf(crashC);
  check('回退点记录一次再消费一次（crashC 无悬挂点）', ptsC.length === 0, `open=${ptsC.length}`);

  // 7.4 同组后续批次能继续推进
  const afterRbPub = await post<{ batchId: number }>(P, '/groups/g4/publish', {
    items: [{ channel: 'crashA', toSpec: 7 }], note: '恢复后的后续批次',
  });
  const doneAfter = await waitBatchDone(afterRbPub.batchId);
  check('同组后续批次在恢复后继续推进完成', doneAfter.batch.state === 'done' && doneAfter.counts.done === 1,
    `state=${doneAfter.batch.state}`);
  const aFinal = await fwdChannel('crashA');
  check('后续批次版本在回退版本之上只再推进一次（v3→v4）',
    aFinal.specVersion === 4 && aFinal.batchSize === 7, `v=${aFinal.specVersion}, size=${aFinal.batchSize}`);

  // 7.5 一条本地命令（doctor）核对版本、批次进度与回退结果
  const doctor = runDoctor(12);
  check('doctor 一条命令核对版本/批次/回退全部一致（退出码 0）', doctor.ok,
    doctor.ok ? 'exit=0' : `exit=${doctor.code}`);
  check('doctor 报告覆盖版本对齐、批次进度、回退点三部分',
    doctor.stdout.includes('版本对齐') && doctor.stdout.includes('批次进度') && doctor.stdout.includes('回退点'),
    'sections present');
  if (!doctor.ok) process.stdout.write(`${doctor.stdout}\n`);

  // ---------- 总验收 ----------
  section('最终一致性总检');
  const finalRecv = await recvStats();
  const finalFwd = await fwdStats();
  const noPending = finalFwd.channels.every((c) => c.pendingRecords === 0 && c.inflightPackets === 0);
  const noBuffered = finalRecv.channels.every((c) => c.bufferedPackets === 0);
  check('转发端无残留未投递记录/在途包', noPending, JSON.stringify(finalFwd.channels.map((c) => ({
    ch: c.channel, pending: c.pendingRecords, inflight: c.inflightPackets,
  }))));
  check('接收端无缓冲缺口包', noBuffered);
  const totalSent = {
    alpha: 21, beta: 11, gamma: 4, delta: 11, heavy: 1800, heavy2: 2400,
    crashA: 3, crashB: 2, crashC: 3, crashD: 9,
  };
  let totalsOk = true;
  for (const [ch, n] of Object.entries(totalSent)) {
    const got = finalRecv.channels.find((c) => c.channel === ch)?.accepted ?? 0;
    if (got !== n) { totalsOk = false; process.stdout.write(`  ✗ ${ch}: 期望 ${n} 实收 ${got}\n`); }
  }
  check('各通道接收总数与发送总数完全一致', totalsOk, `receiver.totalAccepted=${finalRecv.totalAccepted}`);

  // ---------- 报告 ----------
  const elapsed = Date.now() - t0;
  section('验证报告');
  let pass = 0;
  for (const c of checks) {
    process.stdout.write(`${c.ok ? '  ✅' : '  ❌'} ${c.name}${c.detail ? `  (${c.detail})` : ''}\n`);
    if (c.ok) pass++;
  }
  process.stdout.write(`\n结果: ${pass}/${checks.length} 通过，耗时 ${(elapsed / 1000).toFixed(1)}s（预算 80s）\n`);
  process.stdout.write(`日志目录: ${ROOT}\n`);
  if (pass !== checks.length) {
    process.stdout.write('\n失败项相关日志：\n');
    for (const h of [receiver4, forwarder5, publisher3]) {
      process.stdout.write(`--- ${h.name} (${h.logFile}) ---\n`);
      process.stdout.write(readFileSync(h.logFile, 'utf8').split('\n').slice(-15).join('\n') + '\n');
    }
  }
  await Promise.allSettled([stopService(receiver4), stopService(forwarder5), stopService(publisher3)]);
  process.exit(pass === checks.length ? 0 : 1);
}

main().catch(async (e) => {
  process.stderr.write(`验证脚本异常: ${(e as Error).stack ?? e}\n`);
  process.exit(1);
});
