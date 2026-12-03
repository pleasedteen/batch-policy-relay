import { Router } from '../common/http.ts';
import { config } from '../common/config.ts';
import { ReceiverStore, type InboundPacket } from './store.ts';

const store = new ReceiverStore();
const router = new Router();

/** 转发服务投递整包；幂等，重复包返回 duplicate=true */
router.add('POST', '/packets', (_p, body: InboundPacket) => {
  const r = store.ingest(body);
  return r;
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
