import { Router } from '../common/http.ts';
import { config, log, parseEndpoint } from '../common/config.ts';
import { ForwarderStore } from './store.ts';
import { SenderLoop } from './sender.ts';
import { MigrationManager, MigrationStore } from './migration.ts';

const DEFAULT_BATCH_SIZE = 3;
const store = new ForwarderStore();
const loop = new SenderLoop(store);
const migrationStore = new MigrationStore(store.db);
const migration = new MigrationManager(store, migrationStore, () => void loop.tick());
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

router.add('GET', '/channels', () =>
  store.listChannels().map((c) => ({ ...c, route: store.getRoute(c.channel) })),
);
router.add('GET', '/routes', () => ({ routes: store.listRoutes(), default: { host: '127.0.0.1', port: config.receiverPort } }));
router.add('GET', '/stats', () => store.stats());
router.add('GET', '/health', () => ({ uptime: process.uptime() }));

/** 验证用：盘上仍未 ACK 的记录 seq */
router.add('GET', '/channels/:channel/pending', (params) => ({
  channel: params.channel,
  pendingSeqs: store.pendingSeqs(params.channel),
}));

/** 排查/迁移核对用：某通道当前在途包及其完整记录（可用来构造交接后的迟到包探针） */
router.add('GET', '/channels/:channel/inflight-packets', (params) => ({
  channel: params.channel,
  packets: store.listInflightWithRecords(params.channel),
}));

/** 有界性自检：查询计划 + 续传探测平均耗时（不随历史/积压线性增长） */
router.add('GET', '/debug/plans', () => ({ plans: store.queryPlans() }));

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

/** 通道级故障夹具：只让指定通道的投递强制失败，其他通道照常投递（迁移验证用） */
router.add('POST', '/debug/channel-blackhole', (_p, body: { channel?: string; on: boolean }) => {
  if (!body?.channel) throw new Error('channel required');
  loop.setChannelBlackhole(body.channel, body.on === true);
  if (body.on !== true) {
    const n = store.rearmChannelInflight(body.channel, Date.now());
    log('forwarder', `channel-blackhole OFF ${body.channel}，${n} 个在途包重置退避续投`);
    void loop.tick();
  } else {
    log('forwarder', `channel-blackhole ON ${body.channel}（仅该通道投递强制失败）`);
  }
  return { channel: body.channel, channelBlackhole: body.on === true };
});

/** 迁移验证夹具：设置阶段间额外延迟，制造“迁移进行中重启”的确定性窗口 */
router.add('POST', '/debug/migration/fixture', (_p, body: { phaseDelayMs?: number }) => {
  migration.phaseDelayMs = Math.max(0, Number(body?.phaseDelayMs ?? 0) || 0);
  return { phaseDelayMs: migration.phaseDelayMs };
});

router.add('GET', '/debug/bench/:channel', (params, _body, req) => {
  const url = new URL(req.url ?? '/', 'http://localhost');
  const iters = Number(url.searchParams.get('iters') ?? 200);
  return store.benchBuildProbe(params.channel, iters);
});

// ===================== 按通道迁移接收端（值班入口的服务端） =====================

/**
 * 创建指定通道的接收端迁移（幂等状态机的起点）。
 * body: {channel, target: "host:port" | {host,port}, source?: "host:port" | {host,port}}
 * source 缺省取该通道当前路由（即迁移前的旧端）。创建后后台驱动器立即推进，
 * CLI 可用 GET /migrations/:key 轮询到 done/failed。
 */
router.add('POST', '/migrations', (_p, body: {
  channel?: string;
  target?: string | { host: string; port: number };
  source?: string | { host: string; port: number };
}) => {
  const channel = body?.channel;
  if (!channel) throw new Error('channel required');
  const ch = store.getChannel(channel);
  if (!ch) throw new Error(`未知通道 ${channel}；请先 register`);
  const target = asEndpoint(body.target);
  const source = body.source ? asEndpoint(body.source) : store.getRoute(channel);
  if (target.host === source.host && target.port === source.port) {
    throw new Error(`目标端点与当前来源端点相同（${source.host}:${source.port}），无需迁移`);
  }
  const row = migrationStore.create({ channel, source, target });
  log('forwarder', `迁移已创建 ${row.migrationKey}：${channel} ${source.host}:${source.port} -> ${target.host}:${target.port}`);
  migration.kick();
  return row;
});

/** 迁移列表（可按通道过滤）；状态全部持久化，重启后可查 */
router.add('GET', '/migrations', (_p, _body, req) => {
  const url = new URL(req.url ?? '/', 'http://localhost');
  const channel = url.searchParams.get('channel') ?? undefined;
  return { migrations: migrationStore.list(channel) };
});

/** 单个迁移状态/核对明细 */
router.add('GET', '/migrations/:key', (params) => {
  const row = migrationStore.getByKey(params.key);
  if (!row) throw new Error(`migration ${params.key} not found`);
  return row;
});

/** 立即驱动一次迁移推进（CLI 轮询期间可按需调用；正常由节拍驱动） */
router.add('POST', '/migrations/:key/kick', (params) => {
  const row = migrationStore.getByKey(params.key);
  if (!row) throw new Error(`migration ${params.key} not found`);
  migration.kick();
  return row;
});

router.listen(config.forwarderPort, 'forwarder').then((server) => {
  loop.start();
  migration.start();
  const shutdown = () => {
    loop.stop();
    migration.stop();
    server.close(() => {
      store.db.close();
      process.exit(0);
    });
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
});

function asEndpoint(v: string | { host: string; port: number } | undefined): { host: string; port: number } {
  if (typeof v === 'string') return parseEndpoint(v);
  if (v && Number.isInteger(v.port) && v.port > 0 && v.host) return { host: v.host, port: v.port };
  throw new Error('端点必须是 "host:port" 或 {host,port}');
}
