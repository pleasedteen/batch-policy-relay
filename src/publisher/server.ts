import { Router, HttpError, httpCall } from '../common/http.ts';
import { config, log } from '../common/config.ts';
import { PublisherStore } from './store.ts';
import { Scheduler } from './scheduler.ts';
import { faultState } from './fault.ts';

const store = new PublisherStore();
const scheduler = new Scheduler(store);
const router = new Router();

/** 注册通道并归入值班组（幂等；已存在通道不改变当前规格），初始规格同步到转发服务 */
router.add('POST', '/channels', async (_p, body: { channel: string; group: string; batchSize?: number }) => {
  if (!body?.channel || !body?.group) throw new HttpError(400, 'channel and group required');
  const size = body.batchSize ?? 3;
  store.upsertChannel(body.channel, body.group, size);
  // 转发服务不在线时不阻断注册：调度器的对账循环会在它恢复后补齐
  try {
    const resp = await httpCall<{ specVersion: number }>('POST', config.forwarderPort, '/channels/register',
      { channel: body.channel, batchSize: size }, 3000);
    store.markReconciled(body.channel, resp.specVersion);
  } catch (e) {
    log('publisher', `register ${body.channel}: 转发服务暂不可用，已登记待对账 (${(e as Error).message})`);
  }
  return { channel: body.channel, group: body.group, batchSize: size };
});

router.add('GET', '/channels', () => store.listChannels());
router.add('GET', '/groups', () => ({ groups: store.listGroups(), paused: store.listPaused() }));

/** 按组创建发布批次：items 为 [{channel, toSpec}]，逐通道切换，组内排队 */
router.add('POST', '/groups/:group/publish', (params, body: { items: { channel: string; toSpec: number }[]; note?: string }) => {
  if (!Array.isArray(body?.items) || body.items.length === 0) {
    throw new HttpError(400, 'items must be a non-empty array');
  }
  const id = store.createPublishBatch(params.group, body.items, body.note);
  log('publisher', `publish batch #${id} created for group ${params.group} (${body.items.length} channels)`);
  void scheduler.tick();
  return { batchId: id };
});

/** 回退批次：组内各通道回到各自最近一次发布前的规格 */
router.add('POST', '/groups/:group/rollback', (params, body: { note?: string }) => {
  const r = store.createRollbackBatch(params.group, body?.note);
  log('publisher', `rollback batch #${r.batchId} created for group ${params.group}, skipped=${r.skipped.join(',') || '-'}`);
  void scheduler.tick();
  return r;
});

/** 暂停：只拦住还没启动的批次，转发服务的记录接收与投递不受影响 */
router.add('POST', '/groups/:group/pause', (params, body: { reason?: string }) => {
  const changed = store.pauseGroup(params.group, body?.reason);
  log('publisher', `group ${params.group} ${changed ? 'paused' : 'was already paused'}`);
  return { group: params.group, paused: true, changed };
});

router.add('POST', '/groups/:group/resume', (params) => {
  const changed = store.resumeGroup(params.group);
  log('publisher', `group ${params.group} ${changed ? 'resumed' : 'was not paused'}`);
  void scheduler.tick();
  return { group: params.group, paused: false, changed };
});

/** 批次进度 */
router.add('GET', '/batches/:id/progress', (params) => {
  const p = store.progress(Number(params.id));
  if (!p) throw new HttpError(404, `batch ${params.id} not found`);
  return p;
});

router.add('GET', '/batches', () => store.db.prepare('SELECT * FROM batches ORDER BY id DESC LIMIT 20').all());

/** 回退点只读视图（doctor 核对“回退结果”用） */
router.add('GET', '/rollback-points', () => ({ points: store.rollbackPoints() }));

/**
 * 故障夹具（验证/演练）：
 *   POST /debug/fault {"crashAfterSpecChannel":"chA"}  下次该通道规格在转发端生效后立即硬退出
 *   POST /debug/fault {"holdAfterBatchId":7}           批次 #7 结束后冻结调度，后续批次不启动
 *   POST /debug/fault {} 或 {"reset":true}              解除
 *   GET  /debug/fault                                   查询当前夹具状态（重启自动解除）
 */
router.add('POST', '/debug/fault', (_p, body: {
  crashAfterSpecChannel?: string | null;
  holdAfterBatchId?: number | null;
  reset?: boolean;
}) => {
  if (body?.reset) return faultState.reset();
  const patch: Partial<{ crashAfterSpecChannel: string | null; holdAfterBatchId: number | null }> = {};
  // 只透传显式给出的字段，避免一个夹具的 null 默认值清掉另一个夹具
  if (body?.crashAfterSpecChannel !== undefined) patch.crashAfterSpecChannel = body.crashAfterSpecChannel;
  if (body?.holdAfterBatchId !== undefined) patch.holdAfterBatchId = body.holdAfterBatchId;
  return faultState.arm(patch);
});
router.add('GET', '/debug/fault', () => faultState.get());

router.add('GET', '/health', () => ({ uptime: process.uptime() }));

router.listen(config.publisherPort, 'publisher').then((server) => {
  scheduler.start();
  const shutdown = () => {
    scheduler.stop();
    server.close(() => {
      store.db.close();
      process.exit(0);
    });
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
});
