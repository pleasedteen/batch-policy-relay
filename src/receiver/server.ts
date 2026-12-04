import { Router } from '../common/http.ts';
import { config } from '../common/config.ts';
import { ReceiverStore, type InboundPacket } from './store.ts';

const store = new ReceiverStore();
const router = new Router();

/** 故障夹具：实收后丢失整批回执（事务照常提交，连接直接断开，调用方视为投递失败） */
let dropResponse = false;
/** 故障夹具：按 packetKey 拒收坏包（可配置次数），同批其他包不受影响 */
const rejectRemaining = new Map<string, number>();
const isRejected = (key: string): boolean => {
  const left = rejectRemaining.get(key) ?? 0;
  if (left <= 0) return false;
  rejectRemaining.set(key, left - 1);
  return true;
};
/** 提交后按夹具状态决定是否丢回执；返回 true 表示连接已断开、不要再回包 */
function maybeDrop(res: import('node:http').ServerResponse): boolean {
  if (!dropResponse) return false;
  res.socket?.destroy();
  return true;
}

/** 合并投递：多逻辑包一次请求、接收库一个事务、逐包回执（幂等） */
router.add('POST', '/packets/batch', (_p, body: { packets?: InboundPacket[] }, _req, res) => {
  const packets = Array.isArray(body?.packets) ? body.packets : [];
  const r = store.ingestBatch(packets, isRejected);
  if (maybeDrop(res)) return undefined;
  return r;
});

/** 单包投递（兼容入口）；幂等，重复包返回 duplicate=true */
router.add('POST', '/packets', (_p, body: InboundPacket, _req, res) => {
  const r = store.ingestOne(body);
  if (maybeDrop(res)) return undefined;
  return r;
});

/** 故障夹具：丢回执开关。开启后投递请求照常实收，但回执一律丢失 */
router.add('POST', '/debug/drop-response', (_p, body: { on: boolean }) => {
  dropResponse = body?.on === true;
  return { dropResponse };
});

/** 故障夹具：把指定包当作坏包拒收 times 次（默认 1 次），用于混送裁决验证 */
router.add('POST', '/debug/reject', (_p, body: { packetKey: string; times?: number }) => {
  const key = String(body?.packetKey ?? '');
  if (!key) throw new Error('packetKey required');
  const times = Math.max(1, Number(body?.times ?? 1));
  rejectRemaining.set(key, (rejectRemaining.get(key) ?? 0) + times);
  return { packetKey: key, remaining: rejectRemaining.get(key) };
});

/** 健康检查 / 重启探测 */
router.add('GET', '/health', () => ({ uptime: process.uptime() }));

/** 各通道水位、已收条数、缓冲包数，以及投递请求数 / 接收库事务数开销计数 */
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
