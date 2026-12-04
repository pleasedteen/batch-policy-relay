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

export function startService(
  name: 'receiver' | 'forwarder' | 'publisher',
  ports: Ports,
  rootDataDir: string,
  tickMs = 80,
): ServiceHandle {
  const dataDir = join(rootDataDir, name);
  const logFile = join(rootDataDir, `${name}.log`);
  mkdirSync(dataDir, { recursive: true });
  const entry = join(process.cwd(), 'src', name, 'server.ts');
  const env = {
    ...process.env,
    DATA_DIR: rootDataDir,
    RECEIVER_PORT: String(ports.receiver),
    FORWARDER_PORT: String(ports.forwarder),
    PUBLISHER_PORT: String(ports.publisher),
    FORWARDER_TICK_MS: String(tickMs),
    PUBLISHER_TICK_MS: String(tickMs),
    MAX_INFLIGHT: '8',
    SHIPMENT_MAX_PACKETS: '8',
    NODE_NO_WARNINGS: '1',
  };
  const out = openSync(logFile, 'a');
  const proc = spawn(process.execPath, ['--import', 'tsx', entry], {
    env,
    stdio: ['ignore', out, out],
    detached: false,
  });
  const port = ports[name];
  const handle: ServiceHandle = { name, port, proc, dataDir, logFile, logs: logFile };
  liveHandles.push(handle);
  return handle;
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
