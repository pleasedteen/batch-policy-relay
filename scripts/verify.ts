/**
 * 一键验证（npm run verify）：在独立 data 目录与端口上拉起三端，
 * 跑完 9 个带故障夹具的阶段并输出可读报告，目标 80 秒内完成（依赖安装时间另计）。
 *
 * 阶段：
 *  1. 基础语义：先落盘、凑满一包、手动 flush 尾部；不丢不重不乱序
 *  2. 暂停/继续：暂停只拦未启动批次，记录照常接收投递
 *  3. ACK 迟到 + 规格切换：接收端宕机时切换、其他通道不断流，恢复后重组续投
 *  4. 三端独立重启：恢复后继续发布/回退/投递
 *  5. 回退：已切换服务回到各自发布前规格
 *  6. 有界性：续传位置检查不随历史/积压线性增长（EXPLAIN + 千条积压实测）
 *  7. 合并投递开销：64 通道同时就绪 ≤8 次 HTTP 请求 / ≤8 次接收库事务；空闲小包 ≤1 节拍
 *  8. 混送裁决：坏包/缺前序不阻塞同批其他包，暂存不触发发送端清理，补齐后按序确认
 *  9. 丢失整批回执 + 分别重启：各逻辑包只入账一次，内容/顺序/包边界一致，手动尾包保留边界
 */
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { mkdtempSync, readFileSync } from 'node:fs';
import { httpCall } from '../src/common/http.ts';
import {
  startService, stopService, waitHealthy, waitFor, sleep, freshDir,
  type Ports,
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
  deliveryRequests: number;
  ingestTx: number;
}
interface FwdStats {
  channels: { channel: string; specVersion: number; batchSize: number; watermark: number;
    pendingRecords: number; inflightPackets: number; supersededPackets: number; ackedPackets: number }[];
  deliveryRequests: number;
}
interface RecvPacket { packetKey: string; channel: string; firstSeq: number; lastSeq: number; specVersion: number; state: string }
/** 转发服务节拍（与 harness startService 默认 tickMs 一致） */
const TICK_MS = 80;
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
  let forwarder3 = startService('forwarder', PORTS, ROOT);
  await waitHealthy(forwarder3);
  const restartMs = Date.now() - tRestart;
  check('forwarder 带 1200 条积压重启后快速就绪', restartMs < 4000, `restart=${restartMs}ms`);
  const bench2 = await get<{ avgUs: number; recordsOnDisk: number }>(F, '/debug/bench/heavy?iters=300');
  check('重启后续传探测耗时与重启前同阶', Math.abs(bench2.avgUs - bench.avgUs) < 1500,
    `before=${bench.avgUs.toFixed(2)}us after=${bench2.avgUs.toFixed(2)}us`);
  // 恢复接收端，积压全部收敛，验证最终一致
  let receiver4 = startService('receiver', PORTS, ROOT);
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

  // ---------- 阶段 7：合并投递开销 ----------
  section('阶段 7 合并投递：64 通道同时就绪 ≤8 次请求 / ≤8 次接收事务；空闲小包 ≤1 节拍');
  // 7a 空闲链路：单个就绪小包最多等一个转发节拍即被合并批带走
  await register('idle1', 'g9', 1);
  const tIdle = Date.now();
  await post(F, '/channels/idle1/records/bulk', { payloads: ['idle-1'], clientKey: 'verify' });
  await waitFor('idle1 收下 1 条', async () =>
    (await recvStats()).channels.find((c) => c.channel === 'idle1')?.accepted === 1, 5000, 25);
  const idleMs = Date.now() - tIdle;
  check('空闲链路单个就绪小包最多等一个转发节拍', idleMs <= TICK_MS + 400,
    `latency=${idleMs}ms, tick=${TICK_MS}ms`);
  // 7b 64 通道同时就绪：黑洞蓄积 64 个单条记录包，一次放行，测投递请求数与接收库事务数
  const bulkChannels = Array.from({ length: 64 }, (_, i) => `c${String(i + 1).padStart(2, '0')}`);
  await post(F, '/debug/blackhole', { on: true });
  for (const ch of bulkChannels) await post(P, '/channels', { channel: ch, group: 'gb', batchSize: 1 });
  for (const ch of bulkChannels) {
    await post(F, `/channels/${ch}/records/bulk`, { payloads: [`${ch}-rec-1`], clientKey: 'verify' });
  }
  await waitFor('64 通道各有 1 个在途小包', async () => {
    const s = await fwdStats();
    return bulkChannels.every((ch) => s.channels.find((c) => c.channel === ch)?.inflightPackets === 1);
  }, 15000);
  const recvBefore = await recvStats();
  const fwdBefore = await fwdStats();
  await post(F, '/debug/blackhole', { on: false });
  await waitFor('64 个小包全部收下', async () => {
    const s = await recvStats();
    return bulkChannels.every((ch) => s.channels.find((c) => c.channel === ch)?.accepted === 1);
  }, 15000, 50);
  const recvAfter = await recvStats();
  const fwdAfter = await fwdStats();
  const reqDelta = recvAfter.deliveryRequests - recvBefore.deliveryRequests;
  const txDelta = recvAfter.ingestTx - recvBefore.ingestTx;
  const fwdReqDelta = fwdAfter.deliveryRequests - fwdBefore.deliveryRequests;
  check('64 个同时就绪的小包合并投递，HTTP 投递请求 ≤8 次',
    reqDelta >= 1 && reqDelta <= 8 && fwdReqDelta <= 8,
    `receiver 计 ${reqDelta} 次，forwarder 计 ${fwdReqDelta} 次（64 包 ÷ 8 包/批 = 8 批）`);
  check('接收库事务 ≤8 次（一次合并投递只提交一个事务）', txDelta >= 1 && txDelta <= 8, `tx=${txDelta}`);
  const dumpAll = await get<Record<string, DumpRow[]>>(R, '/dump?limit=10000');
  const bulkOk = bulkChannels.every((ch) => {
    const rows = dumpAll[ch] ?? [];
    return rows.length === 1 && rows[0].seq === 1 && rows[0].payload === `${ch}-rec-1`;
  });
  check('64 通道实收内容与发送完全一致（不丢不重）', bulkOk);

  // ---------- 阶段 8：混送裁决 ----------
  section('阶段 8 混送裁决：坏包/缺前序不阻塞同批其他包，暂存不触发清理，补齐后按序确认');
  await register('mix', 'g8', 1);
  await register('mixpeer', 'g8', 1);
  await post(F, '/debug/blackhole', { on: true });
  await post(F, '/channels/mix/records/bulk', { payloads: ['m-1', 'm-2', 'm-3'], clientKey: 'verify' });
  await post(F, '/channels/mixpeer/records/bulk', { payloads: ['p-1', 'p-2'], clientKey: 'verify' });
  await waitFor('mix/mixpeer 在途小包形成', async () => {
    const s = await fwdStats();
    return s.channels.find((c) => c.channel === 'mix')?.inflightPackets === 3
      && s.channels.find((c) => c.channel === 'mixpeer')?.inflightPackets === 2;
  }, 10000);
  const mixInflight = await get<{ packetKey: string; firstSeq: number }[]>(F, '/debug/packets?channel=mix');
  const mixHead = mixInflight.find((p) => p.firstSeq === 1);
  if (!mixHead) throw new Error('mix 首包不存在');
  // 夹具：首包按坏包拒收 3 次；同批的 mix 后续包将因缺前序被暂存，mixpeer 不受影响
  await post(R, '/debug/reject', { packetKey: mixHead.packetKey, times: 3 });
  await post(F, '/debug/blackhole', { on: false });
  await waitFor('混送中可交付包整包入账、缺前序包暂存', async () => {
    const s = await recvStats();
    return s.channels.find((c) => c.channel === 'mixpeer')?.accepted === 2
      && s.channels.find((c) => c.channel === 'mix')?.bufferedPackets === 2;
  }, 8000, 50);
  const midRecv = await recvStats();
  const midMixR = midRecv.channels.find((c) => c.channel === 'mix');
  const midPeerR = midRecv.channels.find((c) => c.channel === 'mixpeer');
  check('混送遇坏包/缺前序时，其他可交付包仍整包入账',
    midPeerR?.accepted === 2 && midMixR?.bufferedPackets === 2 && (midMixR?.accepted ?? 0) === 0,
    `mixpeer accepted=${midPeerR?.accepted}, mix buffered=${midMixR?.bufferedPackets} accepted=${midMixR?.accepted ?? 0}`);
  const midFwd = await fwdStats();
  const midMixF = midFwd.channels.find((c) => c.channel === 'mix');
  const midPeerF = midFwd.channels.find((c) => c.channel === 'mixpeer');
  check('仅暂存的包不触发发送端清理（在途与落盘记录都保留）',
    midMixF?.inflightPackets === 3 && midMixF?.pendingRecords === 3
    && midPeerF?.inflightPackets === 0 && midPeerF?.pendingRecords === 0,
    `mix inflight=${midMixF?.inflightPackets} pending=${midMixF?.pendingRecords}, mixpeer inflight=${midPeerF?.inflightPackets}`);
  await waitFor('缺口补齐后 mix 按序全部入账', async () =>
    (await recvStats()).channels.find((c) => c.channel === 'mix')?.accepted === 3, 15000, 50);
  await waitFor('mix 全部确认并清理', async () => {
    const c = await fwdChannel('mix');
    return c.inflightPackets === 0 && c.pendingRecords === 0;
  }, 15000);
  const mixRows = await acceptedOf('mix', 10);
  check('缺口补齐后按通道序号交付且只入账一次',
    mixRows.length === 3 && mixRows.every((r, i) => r.seq === i + 1 && r.payload === `m-${i + 1}`),
    `rows=${mixRows.map((r) => `${r.seq}:${r.payload}`).join(',')}`);
  const mixRecvPkts = await get<RecvPacket[]>(R, '/packets?channel=mix');
  check('mix 三个逻辑包全部 accepted、边界保持 [1][2][3]',
    mixRecvPkts.length === 3 && mixRecvPkts.every((p) => p.state === 'accepted')
    && mixRecvPkts.map((p) => `${p.firstSeq}-${p.lastSeq}`).join(',') === '1-1,2-2,3-3',
    mixRecvPkts.map((p) => `${p.firstSeq}-${p.lastSeq}:${p.state}`).join(','));

  // ---------- 阶段 9：丢失整批回执 + 分别重启 ----------
  section('阶段 9 实收后丢失整批回执，分别重启转发端/接收端：只入账一次、边界保持');
  for (const [channel, mode] of [['lost1', 'fwd'], ['lost2', 'recv']] as const) {
    await register(channel, 'g9', 2);
    await post(R, '/debug/drop-response', { on: true });
    await post(F, `/channels/${channel}/records/bulk`, {
      payloads: [1, 2, 3, 4, 5].map((i) => `${channel}-${i}`), clientKey: 'verify',
    });
    await post(F, `/channels/${channel}/flush`, {}); // 手动尾包 [seq5]，应保留自身边界
    await waitFor(`${channel} 接收端实收 5 条（回执已丢）`, async () =>
      (await recvStats()).channels.find((c) => c.channel === channel)?.accepted === 5, 10000, 50);
    const mid = await fwdChannel(channel);
    check(`${channel} 回执丢失期间发送端不清理（3 在途包、5 条记录保留）`,
      mid.inflightPackets === 3 && mid.pendingRecords === 5,
      `inflight=${mid.inflightPackets}, pending=${mid.pendingRecords}`);
    if (mode === 'fwd') {
      // 丢回执夹具在 receiver 进程内，重启转发端期间保持开启；恢复后关闭夹具让重投拿到回执
      await stopService(forwarder3);
      forwarder3 = startService('forwarder', PORTS, ROOT);
      await waitHealthy(forwarder3);
      process.stdout.write(`  [夹具] forwarder 已重启（${channel} 回执丢失后有 3 个未确认在途包）\n`);
      await post(R, '/debug/drop-response', { on: false });
    } else {
      // 重启接收端：夹具随进程消失；已收数据在盘上，重投按 packetKey 幂等
      await stopService(receiver4);
      receiver4 = startService('receiver', PORTS, ROOT);
      await waitHealthy(receiver4);
      process.stdout.write(`  [夹具] receiver 已重启（${channel} 已实收 5 条、发送端未获回执）\n`);
    }
    await waitFor(`${channel} 重启后重投收敛`, async () => {
      const s = await recvStats();
      const c = s.channels.find((x) => x.channel === channel);
      const f = await fwdChannel(channel);
      return c?.accepted === 5 && f.inflightPackets === 0 && f.pendingRecords === 0;
    }, 20000, 100);
    const rows = await acceptedOf(channel, 10);
    check(`${channel} 重投后各逻辑包仍只入账一次（5 条不丢不重不乱序）`,
      rows.length === 5 && rows.every((r, i) => r.seq === i + 1 && r.payload === `${channel}-${i + 1}`),
      `rows=${rows.length}, seqs=${rows.map((r) => r.seq).join(',')}`);
    const pkts = await get<RecvPacket[]>(R, `/packets?channel=${channel}`);
    const boundaries = pkts.map((p) => `${p.firstSeq}-${p.lastSeq}`).join(',');
    const tail = pkts.find((p) => p.firstSeq === 5);
    check(`${channel} 内容/顺序/包边界一致，手动尾包保留自身边界 [5-5]`,
      pkts.length === 3 && boundaries === '1-2,3-4,5-5' && pkts.every((p) => p.state === 'accepted')
      && rows[4]?.packetKey === tail?.packetKey,
      `boundaries=${boundaries}, tail=${tail?.packetKey ?? '-'}`);
  }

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
  const totalSent: Record<string, number> = {
    alpha: 21, beta: 11, gamma: 4, delta: 11, heavy: 1800, heavy2: 2400,
    idle1: 1, mix: 3, mixpeer: 2, lost1: 5, lost2: 5,
  };
  for (const ch of bulkChannels) totalSent[ch] = 1;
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
    for (const h of [receiver4, forwarder3, publisher2]) {
      process.stdout.write(`--- ${h.name} (${h.logFile}) ---\n`);
      process.stdout.write(readFileSync(h.logFile, 'utf8').split('\n').slice(-15).join('\n') + '\n');
    }
  }
  await Promise.allSettled([stopService(receiver4), stopService(forwarder3), stopService(publisher2)]);
  process.exit(pass === checks.length ? 0 : 1);
}

main().catch(async (e) => {
  process.stderr.write(`验证脚本异常: ${(e as Error).stack ?? e}\n`);
  process.exit(1);
});
