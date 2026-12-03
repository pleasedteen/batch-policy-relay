#!/usr/bin/env node
/**
 * 停止本地三端服务。纯 Node + /proc，无 lsof/fuser/ss 依赖。
 * 优先走廉价的命令行匹配（本项目三端入口路径特征明确），失败再按端口 socket inode 定位。
 */
import { readFileSync, readdirSync, existsSync } from 'node:fs';
import { config } from '../src/common/config.ts';

const ports = new Set([config.receiverPort, config.forwarderPort, config.publisherPort]);
const serviceNames = ['receiver', 'forwarder', 'publisher'];
const self = process.pid;

function cmdlinePids(): number[] {
  const out: number[] = [];
  let entries: string[];
  try { entries = readdirSync('/proc'); } catch { return out; }
  for (const entry of entries) {
    if (!/^[0-9]+$/.test(entry) || Number(entry) === self) continue;
    try {
      const cmd = readFileSync(`/proc/${entry}/cmdline`, 'utf8').replace(/\0/g, ' ');
      if (serviceNames.some((s) => cmd.includes(`src/${s}/server.ts`))) {
        out.push(Number(entry));
      }
    } catch { /* 进程消失，忽略 */ }
  }
  return out;
}

/** 按端口找 LISTEN socket inode，再反查持有它的进程（仅扫描命令行命中的候选，避免遍历全 /proc/fd） */
function portPids(candidates: number[]): number[] {
  const wantInodes = new Set<string>();
  for (const file of ['/proc/net/tcp', '/proc/net/tcp6']) {
    if (!existsSync(file)) continue;
    let lines: string[];
    try { lines = readFileSync(file, 'utf8').trim().split('\n').slice(1); } catch { continue; }
    for (const line of lines) {
      const c = line.trim().split(/\s+/);
      if (c[3] !== '0A') continue;
      const port = parseInt(c[1].split(':')[1], 16);
      if (ports.has(port) && c[9] !== '0') wantInodes.add(c[9]);
    }
  }
  if (wantInodes.size === 0) return [];
  const found = new Set<number>();
  for (const pid of candidates) {
    let fds: string[];
    try { fds = readdirSync(`/proc/${pid}/fd`); } catch { continue; }
    for (const fd of fds) {
      try {
        const link = readFileSync(`/proc/${pid}/fd/${fd}`, 'utf8');
        const m = link.match(/socket:\[([0-9]+)\]/);
        if (m && wantInodes.has(m[1])) { found.add(pid); break; }
      } catch { /* fd 消失，忽略 */ }
    }
  }
  return [...found];
}

const byCmd = cmdlinePids();
const pids = byCmd.length > 0 ? byCmd : portPids(cmdlinePids());

if (pids.length === 0) {
  process.stdout.write('没有发现运行中的服务\n');
  process.exit(0);
}
for (const pid of pids) {
  try {
    process.kill(pid, 'SIGTERM');
    process.stdout.write(`已停止 pid ${pid}\n`);
  } catch (e) {
    process.stdout.write(`停止 pid ${pid} 失败: ${(e as Error).message}\n`);
  }
}
