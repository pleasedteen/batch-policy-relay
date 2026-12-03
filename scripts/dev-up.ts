#!/usr/bin/env node
/**
 * 本地一键启动三端服务（前台运行，Ctrl-C 一并退出）。
 * 数据落在 ./data/<service>/，端口见 common/config.ts，可用环境变量覆盖。
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const services = ['receiver', 'forwarder', 'publisher'] as const;
const procs: ChildProcess[] = [];

for (const name of services) {
  const proc = spawn(
    process.execPath,
    ['--import', 'tsx', join(root, 'src', name, 'server.ts')],
    { stdio: ['ignore', 'pipe', 'pipe'], env: process.env },
  );
  const tag = name.padEnd(9);
  proc.stdout.on('data', (d: Buffer) => process.stdout.write(d.toString().split('\n').filter(Boolean).map((l: string) => `[${tag}] ${l}`).join('\n') + '\n'));
  proc.stderr.on('data', (d: Buffer) => process.stderr.write(d.toString().split('\n').filter(Boolean).map((l: string) => `[${tag}] ${l}`).join('\n') + '\n'));
  procs.push(proc);
}

const shutdown = (code = 0): void => {
  for (const p of procs) {
    if (p.exitCode === null) p.kill('SIGTERM');
  }
  setTimeout(() => process.exit(code), 500);
};
process.on('SIGINT', () => shutdown(0));
process.on('SIGTERM', () => shutdown(0));
for (const p of procs) {
  p.on('exit', (code) => {
    if (code !== 0 && code !== null) shutdown(1);
  });
}
