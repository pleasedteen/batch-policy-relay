import { Router, sendJson } from '../common/http.ts';
import { config } from '../common/config.ts';
import { ReceiverStore, FencedChannelError, type InboundPacket } from './store.ts';

const store = new ReceiverStore();
const router = new Router();

/** 转发服务投递整包；幂等，重复包返回 duplicate=true；已围栏通道返回 409 channel_fenced */
router.add('POST', '/packets', (_p, body: InboundPacket, _req, res) => {
  try {
    return store.ingest(body);
  } catch (e) {
    if (e instanceof FencedChannelError) {
      sendJson(res, 409, {
        ok: false,
        code: 'channel_fenced',
        fenced: true,
        migrationKey: e.migrationKey,
        watermark: e.watermark,
        error: `[channel_fenced] ${e.message}`,
      });
      return;
    }
    throw e;
  }
});

/** 健康检查 / 重启探测 */
router.add('GET', '/health', () => ({ uptime: process.uptime() }));

/** 各通道水位、已收条数、缓冲包数 */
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

// ===================== 按通道迁移：旧端围栏 / 历史导出 / 新端导入 / 核对 =====================

/** 迁移第一步：在旧端持久化通道围栏，返回交接时刻水位与计数 */
router.add('POST', '/migrate/fence', (_p, body: { channel?: string; migrationKey?: string }) => {
  if (!body?.channel || !body.migrationKey) throw new Error('channel and migrationKey required');
  return store.fenceChannel(body.channel, body.migrationKey);
});

/** 迁移复制：键集分页导出旧端已完整收下的原包（含负载归属） */
router.add('GET', '/migrate/export', (_p, _body, req) => {
  const url = new URL(req.url ?? '/', 'http://localhost');
  const channel = url.searchParams.get('channel') ?? '';
  if (!channel) throw new Error('channel required');
  const cursorFirst = Number(url.searchParams.get('cursorFirstSeq') ?? 0);
  const cursorKey = url.searchParams.get('cursorPacketKey') ?? '';
  const limit = Number(url.searchParams.get('limit') ?? 100);
  const cursor = cursorFirst > 0 || cursorKey ? { firstSeq: cursorFirst, packetKey: cursorKey } : null;
  return store.exportChannel(channel, cursor, limit);
});

/** 迁移复制：新端按原包键幂等导入历史快照（可整页重放、可重启续跑） */
router.add(
  'POST',
  '/migrate/import',
  (_p, body: { migrationKey?: string; channel?: string; packets?: unknown[] }) => {
    if (!body?.channel || !body.migrationKey || !Array.isArray(body.packets)) {
      throw new Error('migrationKey, channel and packets[] required');
    }
    return store.importSnapshot(
      body.migrationKey,
      body.channel,
      body.packets as Parameters<ReceiverStore['importSnapshot']>[2],
    );
  },
);

/** 迁移核对：通道完整清单（原包键/边界/规格版本 + 权威记录与负载归属 + 围栏状态） */
router.add('GET', '/migrate/manifest', (_p, _body, req) => {
  const url = new URL(req.url ?? '/', 'http://localhost');
  const channel = url.searchParams.get('channel') ?? '';
  if (!channel) throw new Error('channel required');
  return store.manifest(channel);
});

/** 迁移状态：该接收端上某通道的围栏/水位 */
router.add('GET', '/migrate/status', (_p, _body, req) => {
  const url = new URL(req.url ?? '/', 'http://localhost');
  const channel = url.searchParams.get('channel') ?? '';
  if (!channel) throw new Error('channel required');
  return store.migrationStatus(channel);
});

router.listen(config.receiverPort, 'receiver').then((server) => {
  const shutdown = () => {
    server.close(() => {
      store.db.close();
      process.exit(0);
    });
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
});
