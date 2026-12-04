import { Router } from '../common/http.ts';
import { config, log } from '../common/config.ts';
import { ForwarderStore } from './store.ts';
import { SenderLoop } from './sender.ts';

const DEFAULT_BATCH_SIZE = 3;
const store = new ForwarderStore();
const loop = new SenderLoop(store);
const router = new Router();

/** 幂等注册：通道已存在则保持当前规格不动（绝不覆盖运行中的规格） */
router.add('POST', '/channels/register', (_p, body: { channel: string; batchSize: number }) => {
  const size = Number(body?.batchSize);
  if (!body?.channel || !Number.isInteger(size) || size <= 0) {
    throw new Error('channel and positive integer batchSize required');
  }
  const r = store.registerChannel(body.channel, size);
  return { ...r, channel: body.channel, specVersion: store.getChannel(body.channel)?.spec_version ?? 1 };
});

/** 记录入口：先落盘（同步事务），返回通道内全局 seq */
router.add('POST', '/channels/:channel/records', (params, body: { payload?: unknown; clientKey?: string | null }) => {
  if (body?.payload === undefined) throw new Error('payload required');
  const seq = store.ingest(
    params.channel,
    typeof body.payload === 'string' ? body.payload : JSON.stringify(body.payload),
    body.clientKey ?? null,
    DEFAULT_BATCH_SIZE,
  );
  // 让手动/高频写入尽快进入组包节拍
  void loop.tick();
  return { channel: params.channel, seq, persisted: true };
});

/** 批量落盘入口（夹具/灌数据用），单事务分配连续 seq */
router.add('POST', '/channels/:channel/records/bulk', (params, body: { payloads?: unknown[]; clientKey?: string | null }) => {
  if (!Array.isArray(body?.payloads) || body.payloads.length === 0) {
    throw new Error('payloads must be a non-empty array');
  }
  const payloads = body.payloads.map((p) => (typeof p === 'string' ? p : JSON.stringify(p)));
  const seqs = store.ingestMany(params.channel, payloads, body.clientKey ?? null, DEFAULT_BATCH_SIZE);
  void loop.tick();
  return { channel: params.channel, count: seqs.length, firstSeq: seqs[0], lastSeq: seqs.at(-1) };
});

/**
 * 规格切换：新规格立即生效，在途旧包全部置 superseded，
 * 其记录在下一节拍按新规格重新组包；已 ACK 的包不受影响。
 */
router.add('POST', '/channels/:channel/spec', (params, body: { batchSize: number }) => {
  const size = Number(body?.batchSize);
  if (!Number.isInteger(size) || size <= 0) throw new Error('batchSize must be a positive integer');
  const r = store.applySpec(params.channel, size);
  log('forwarder', `spec switch ${params.channel} -> batchSize=${size} v${r.specVersion}, superseded=${r.superseded}`);
  void loop.tick();
  return { channel: params.channel, ...r };
});

/** 值班人员手动发出不足一包的尾部记录（已在途的不受影响） */
router.add('POST', '/channels/:channel/flush', (params) => {
  const created = store.buildPacket(params.channel, true);
  void loop.tick();
  return { channel: params.channel, packetCreated: created };
});

router.add('GET', '/channels', () => store.listChannels());
router.add('GET', '/stats', () => store.stats());
router.add('GET', '/health', () => ({ uptime: process.uptime() }));

/** 验证用：盘上仍未 ACK 的记录 seq */
router.add('GET', '/channels/:channel/pending', (params) => ({
  channel: params.channel,
  pendingSeqs: store.pendingSeqs(params.channel),
}));

/** 有界性自检：查询计划 + 续传探测平均耗时（不随历史/积压线性增长） */
router.add('GET', '/debug/plans', () => ({ plans: store.queryPlans() }));

/** 验证用：转发端包清单（含 packetKey / 边界 / 状态），可核对包边界不被运输层合并改变 */
router.add('GET', '/debug/packets', (_p, _body, req) => {
  const url = new URL(req.url ?? '/', 'http://localhost');
  const channel = url.searchParams.get('channel') ?? undefined;
  return store.listPackets(channel);
});

/** 故障夹具：ACK 黑洞开关，确定性制造在途包；关闭时重置退避立即续投 */
router.add('POST', '/debug/blackhole', (_p, body: { on: boolean }) => {
  loop.blackhole = body?.on === true;
  if (!loop.blackhole) {
    const n = store.rearmInflight(Date.now());
    log('forwarder', `blackhole OFF，${n} 个在途包已重置退避立即续投`);
    void loop.tick();
  } else {
    log('forwarder', 'blackhole ON（投递全部强制失败）');
  }
  return { blackhole: loop.blackhole };
});
router.add('GET', '/debug/bench/:channel', (params, _body, req) => {
  const url = new URL(req.url ?? '/', 'http://localhost');
  const iters = Number(url.searchParams.get('iters') ?? 200);
  return store.benchBuildProbe(params.channel, iters);
});

router.listen(config.forwarderPort, 'forwarder').then((server) => {
  loop.start();
  const shutdown = () => {
    loop.stop();
    server.close(() => {
      store.db.close();
      process.exit(0);
    });
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
});
