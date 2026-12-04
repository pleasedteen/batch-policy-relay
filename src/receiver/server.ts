import { Router, HttpError } from '../common/http.ts';
import { config, log } from '../common/config.ts';
import {
  ReceiverStore, MigrationFencedError, receiverInstanceName,
  type InboundPacket, type FenceInput, type SeedInput,
} from './store.ts';

const store = new ReceiverStore();
const router = new Router();

/**
 * 故障夹具（验证迁移用）：开启后，/packets 仍先完整落盘裁决（原端确实实收），
 * 但在响应阶段直接销毁连接、永不回 ACK —— 精确模拟“原端实收后确认被扣住”。
 * 可按通道限定；进程重启后夹具状态自然清空。
 */
const ackDrop = {
  on: false,
  channel: null as string | null,
  droppedRequests: 0,
  lastPacketKey: null as string | null,
  lastAt: 0,
};

/** 转发服务投递整包；幂等，重复包返回 duplicate=true */
router.add('POST', '/packets', (_p, body: InboundPacket, req) => {
  let r: ReturnType<ReceiverStore['ingest']>;
  try {
    r = store.ingest(body);
  } catch (e) {
    // 通道已迁出本实例：以 409 + 业务码拒绝，转发端据此识别迁移栅栏并改投当前路由
    if (e instanceof MigrationFencedError) throw new HttpError(409, e.message, e.code);
    throw e;
  }
  if (ackDrop.on && (!ackDrop.channel || ackDrop.channel === body.channel)) {
    ackDrop.droppedRequests += 1;
    ackDrop.lastPacketKey = body.packetKey;
    ackDrop.lastAt = Date.now();
    log(
      'receiver',
      `ack-drop 夹具：${body.channel} 包 ${body.packetKey} 已实收(wm=${r.watermark}, accepted=${r.newlyAccepted})，` +
        `确认被扣住（销毁连接，第 ${ackDrop.droppedRequests} 次）`,
    );
    // 不发送任何 HTTP 响应：销毁底层 socket，转发端收到连接错误/超时后按退避重试
    req.socket.destroy();
    return new Promise<never>(() => { /* ACK 永不发出 */ });
  }
  return r;
});

/** 健康检查 / 重启探测 */
router.add('GET', '/health', () => ({ uptime: process.uptime(), instance: receiverInstanceName() }));

/** 各通道水位、已收条数、缓冲包数与迁移权属 */
router.add('GET', '/stats', () => store.stats());

/** 实际收下的记录（验证与人工排查用） */
router.add('GET', '/dump', (_p, _body, req) => {
  const url = new URL(req.url ?? '/', 'http://localhost');
  const channel = url.searchParams.get('channel') ?? undefined;
  const limit = Number(url.searchParams.get('limit') ?? 500);
  return store.dump(channel, limit);
});

/** 验证用：接收端见过的包（含状态与规格版本，证明切换前后整包留痕） */
router.add('GET', '/packets', (_p, _body, req) => {
  const url = new URL(req.url ?? '/', 'http://localhost');
  const channel = url.searchParams.get('channel') ?? undefined;
  return store.listPackets(channel);
});

/** 迁移：查询某通道在本实例的实收边界（水位 + 已收区间 + 缓冲整包） */
router.add('GET', '/migration/boundary', (_p, _body, req) => {
  const url = new URL(req.url ?? '/', 'http://localhost');
  const channel = url.searchParams.get('channel');
  if (!channel) throw new HttpError(400, 'channel query parameter required');
  return store.boundary(channel);
});

/**
 * 迁移源端栅栏：原子拍下最后实收水位并封闭该通道。
 * 幂等：同一 migrationId 重复调用（含本进程重启后）返回同一边界。
 */
router.add('POST', '/migrate/fence', (_p, body: FenceInput) => {
  if (!body?.migrationId || !body.channel || !Number.isInteger(body.epoch)) {
    throw new HttpError(400, 'migrationId, channel and integer epoch required');
  }
  const report = store.fenceSource(body);
  log(
    'receiver',
    `迁移栅栏 ${body.migrationId} channel=${body.channel} cutSeq=${report.cutSeq} ` +
      `accepted=${report.acceptedCount}${report.reused ? ' (幂等复用)' : ' (新封闭)'}`,
  );
  return report;
});

/** 迁移目标端播种：从源端 cutSeq 之后承接（水位单调，重复/重启调用安全） */
router.add('POST', '/migrate/seed', (_p, body: SeedInput) => {
  if (!body?.migrationId || !body.channel || !Number.isFinite(body.cutSeq)) {
    throw new HttpError(400, 'migrationId, channel and numeric cutSeq required');
  }
  const report = store.seedTarget(body);
  log(
    'receiver',
    `迁移播种 ${body.migrationId} channel=${body.channel} cutSeq=${report.cutSeq} ` +
      `watermark=${report.watermark}${report.reused ? ' (幂等复用)' : ''}`,
  );
  return report;
});

/** 本实例全部通道的迁移权属记录（重启后仍在 SQLite） */
router.add('GET', '/migrations', () => ({ instance: receiverInstanceName(), ownerships: store.listOwnerships() }));

/** 故障夹具：ACK 扣住开关（可按通道） */
router.add('POST', '/debug/ack-drop', (_p, body: { on?: boolean; channel?: string | null }) => {
  ackDrop.on = body?.on === true;
  ackDrop.channel = body?.channel ? String(body.channel) : null;
  if (ackDrop.on) {
    ackDrop.droppedRequests = 0;
    ackDrop.lastPacketKey = null;
    ackDrop.lastAt = 0;
  }
  log('receiver', `ack-drop 夹具 ${ackDrop.on ? `ON（channel=${ackDrop.channel ?? 'ALL'}）` : 'OFF'}`);
  return { ackDrop: { ...ackDrop } };
});

router.add('GET', '/debug/fixtures', () => ({ ackDrop: { ...ackDrop } }));

router.listen(config.receiverPort, `receiver:${receiverInstanceName()}`).then((server) => {
  const shutdown = () => {
    server.close(() => {
      store.db.close();
      process.exit(0);
    });
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
});
