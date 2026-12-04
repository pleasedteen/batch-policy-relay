import { spawn, type ChildProcess } from 'node:child_process';
import { rmSync, mkdirSync, openSync } from 'node:fs';
import { join } from 'node:path';
import { httpCall } from '../src/common/http.ts';

export interface ServiceHandle {
  name: string;
  port: number;
  proc: ChildProcess;
  dataDir: string;
  logFile: string;
  logs: string;
}

export interface Ports {
  receiver: number;
  forwarder: number;
  publisher: number;
}

/** 以独立数据目录与端口拉起一个服务进程（tsx 直跑 TS） */
const liveHandles: ServiceHandle[] = [];

export interface InstanceSpec {
  /** 句柄/日志标签，如 'receiver-b' */
  name: string;
  /** 入口 src/<service>/server.ts；默认与 name 相同 */
  service?: 'receiver' | 'forwarder' | 'publisher';
  port: number;
  rootDataDir: string;
  /** DATA_DIR 下的数据库子目录/库名（接收端多实例用，默认 service 名） */
  dataName?: string;
  tickMs?: number;
  /** 追加/覆盖的环境变量（如 RECEIVER_INSTANCE_NAME） */
  extraEnv?: Record<string, string>;
  /** 同组其他服务的端口（用于进程内出站调用，如 forwarder 的默认 receiver） */
  envPorts?: Ports;
}

/** 通用实例启动：支持同一服务的多个本地实例（独立端口、独立 SQLite 目录） */
export function startInstance(spec: InstanceSpec): ServiceHandle {
  const service = spec.service ?? (spec.name as 'receiver' | 'forwarder' | 'publisher');
  const dataName = spec.dataName ?? service;
  const dataDir = join(spec.rootDataDir, dataName);
  const logFile = join(spec.rootDataDir, `${spec.name}.log`);
  mkdirSync(dataDir, { recursive: true });
  const entry = join(process.cwd(), 'src', service, 'server.ts');
  const ep = spec.envPorts;
  // 本实例监听端口用 spec.port；其他服务端口取同组 envPorts（forwarder 据此找默认 receiver）
  const env: NodeJS.ProcessEnv = {
    ...process.env,
    DATA_DIR: spec.rootDataDir,
    RECEIVER_PORT: String(service === 'receiver' ? spec.port : ep?.receiver ?? process.env.RECEIVER_PORT ?? '7101'),
    FORWARDER_PORT: String(service === 'forwarder' ? spec.port : ep?.forwarder ?? process.env.FORWARDER_PORT ?? '7102'),
    PUBLISHER_PORT: String(service === 'publisher' ? spec.port : ep?.publisher ?? process.env.PUBLISHER_PORT ?? '7103'),
    FORWARDER_TICK_MS: String(spec.tickMs ?? 80),
    PUBLISHER_TICK_MS: String(spec.tickMs ?? 80),
    MAX_INFLIGHT: '8',
    NODE_NO_WARNINGS: '1',
    ...(spec.extraEnv ?? {}),
  };
  // 接收端多实例：让其 SQLite 落在独立子目录
  if (service === 'receiver') env.RECEIVER_INSTANCE_NAME = spec.dataName ?? spec.name;
  const out = openSync(logFile, 'a');
  const proc = spawn(process.execPath, ['--import', 'tsx', entry], {
    env,
    stdio: ['ignore', out, out],
    detached: false,
  });
  const handle: ServiceHandle = { name: spec.name, port: spec.port, proc, dataDir, logFile, logs: logFile };
  liveHandles.push(handle);
  return handle;
}

export function startService(
  name: 'receiver' | 'forwarder' | 'publisher',
  ports: Ports,
  rootDataDir: string,
  tickMs = 80,
): ServiceHandle {
  return startInstance({ name, service: name, port: ports[name], rootDataDir, dataName: name, tickMs, envPorts: ports });
}

/** 异常退出时兜底回收所有服务，避免孤儿进程占端口 */
export function cleanupAll(): void {
  for (const h of liveHandles) {
    if (h.proc.exitCode === null) {
      h.proc.kill('SIGTERM');
      h.proc.kill('SIGKILL');
    }
  }
}
for (const sig of ['exit', 'SIGINT', 'SIGTERM'] as const) {
  process.on(sig, cleanupAll);
}

/** 等服务健康检查通过：连续两次成功（间隔 120ms）才算就绪，消除重启监听窗口 */
export async function waitHealthy(handle: ServiceHandle, timeoutMs = 10000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  let lastErr = '';
  let streak = 0;
  while (Date.now() < deadline) {
    try {
      await httpCall('GET', handle.port, '/health', undefined, 1000);
      streak += 1;
      if (streak >= 2) return;
      await sleep(120);
    } catch (e) {
      streak = 0;
      lastErr = (e as Error).message;
      await sleep(100);
    }
  }
  throw new Error(`${handle.name} 未在 ${timeoutMs}ms 内就绪: ${lastErr}`);
}

export async function stopService(handle: ServiceHandle, timeoutMs = 5000): Promise<void> {
  if (handle.proc.exitCode !== null) return;
  handle.proc.kill('SIGTERM');
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (handle.proc.exitCode !== null) return;
    await sleep(50);
  }
  handle.proc.kill('SIGKILL');
}

export function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

export function freshDir(dir: string): string {
  rmSync(dir, { recursive: true, force: true });
  mkdirSync(dir, { recursive: true });
  return dir;
}

/** 轮询直到断言通过或超时 */
export async function waitFor(desc: string, fn: () => Promise<boolean> | boolean, timeoutMs: number, intervalMs = 100): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  let last = '';
  while (Date.now() < deadline) {
    try {
      if (await fn()) return;
    } catch (e) {
      last = (e as Error).message;
    }
    await sleep(intervalMs);
  }
  throw new Error(`等待超时 [${desc}]${last ? `: ${last}` : ''}`);
}
