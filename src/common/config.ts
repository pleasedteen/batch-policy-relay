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
};

export function serviceDir(name: string): string {
  const dir = join(config.dataDir, name);
  mkdirSync(dir, { recursive: true });
  return dir;
}

/** 解析值班参数里的接收端端点：`host:port`、`port`（默认 127.0.0.1）或 `http://host:port` */
export function parseEndpoint(text: string): { host: string; port: number } {
  let s = text.trim();
  if (/^https?:\/\//.test(s)) s = new URL(s).host;
  if (s.includes(':')) {
    const [host, portStr] = s.split(':');
    const port = Number(portStr);
    if (!host || !Number.isInteger(port) || port <= 0 || port > 65535) {
      throw new Error(`非法端点 ${text}，应为 host:port`);
    }
    return { host, port };
  }
  const port = Number(s);
  if (!Number.isInteger(port) || port <= 0 || port > 65535) {
    throw new Error(`非法端点 ${text}，应为 host:port 或端口号`);
  }
  return { host: '127.0.0.1', port };
}

/** 端点的可展示字符串 */
export function endpointText(e: { host: string; port: number }): string {
  return `${e.host}:${e.port}`;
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
