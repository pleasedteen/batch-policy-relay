import { mkdirSync } from 'node:fs';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { log } from './http.ts';
export { log };

/** 进程内每个数据库文件只允许一个连接，杜绝 WAL 多连接快照漂移 */
const dbRegistry = new Map<string, DatabaseSync>();

/** 本地端口与目录约定，均可通过环境变量覆盖（验证脚本用它隔离实例） */
export const config = {
  receiverPort: Number(process.env.RECEIVER_PORT ?? 7101),
  forwarderPort: Number(process.env.FORWARDER_PORT ?? 7102),
  publisherPort: Number(process.env.PUBLISHER_PORT ?? 7103),
  dataDir: process.env.DATA_DIR ?? join(process.cwd(), 'data'),
  /** 转发服务后台组包/投递节拍 */
  forwarderTickMs: Number(process.env.FORWARDER_TICK_MS ?? 250),
  /** 发布端后台调度节拍 */
  publisherTickMs: Number(process.env.PUBLISHER_TICK_MS ?? 250),
  /** 单通道最多在途包数（滑动窗口） */
  maxInflightPerChannel: Number(process.env.MAX_INFLIGHT ?? 4),
  /** 一次合并投递请求最多携带的逻辑包数（运输层合并，不改包边界） */
  shipmentMaxPackets: Number(process.env.SHIPMENT_MAX_PACKETS ?? 8),
};

export function serviceDir(name: string): string {
  const dir = join(config.dataDir, name);
  mkdirSync(dir, { recursive: true });
  return dir;
}

export function openDb(name: string, schemaSql: string): DatabaseSync {
  const dir = serviceDir(name);
  const file = join(dir, `${name}.sqlite`);
  const existing = dbRegistry.get(file);
  if (existing) {
    // 同文件复用唯一连接（schema 已是幂等 CREATE IF NOT EXISTS）
    existing.exec(schemaSql);
    return existing;
  }
  const db = new DatabaseSync(file);
  // WAL 让重启恢复更稳；单连接 + DatabaseSync 串行化，避免多连接快照漂移
  db.exec('PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA foreign_keys=ON;');
  db.exec(schemaSql);
  dbRegistry.set(file, db);
  return db;
}
