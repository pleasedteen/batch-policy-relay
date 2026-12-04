#!/usr/bin/env node
/**
 * 值班操作 CLI（同时也是一套可编程的本地发布工具）
 *
 * 用法：
 *   npm run cli -- register <channel> <group> [batchSize]
 *   npm run cli -- groups
 *   npm run cli -- publish <group> <channel=size> [channel=size ...] [--note 文本]
 *   npm run cli -- rollback <group>
 *   npm run cli -- pause <group> [reason]
 *   npm run cli -- resume <group>
 *   npm run cli -- progress [batchId]
 *   npm run cli -- send <channel> <payload>            # 向转发服务写一条记录
 *   npm run cli -- send-many <channel> <count> [prefix]
 *   npm run cli -- flush <channel>                     # 手动发出不足一包的尾部
 *   npm run cli -- stats                               # 三端状态总览
 *   npm run cli -- doctor [--wait 秒]                  # 一条命令核对版本/批次进度/回退结果
 *   npm run cli -- receiver-dump [channel]             # 接收端实际收下的记录
 */
import { config } from '../common/config.ts';
import { httpCall } from '../common/http.ts';

const P = config.publisherPort;
const F = config.forwarderPort;
const R = config.receiverPort;

function fail(msg: string): never {
  process.stderr.write(`错误: ${msg}\n`);
  process.exit(1);
}

async function main(): Promise<void> {
  const [cmd, ...rest] = process.argv.slice(2);
  if (!cmd || cmd === '-h' || cmd === '--help') {
    process.stdout.write(`${process.env.npm_package_description ?? ''}\n用法见文件头注释，或阅读 README.md\n`);
    return;
  }

  switch (cmd) {
    case 'register': {
      const [channel, group, size] = rest;
      if (!channel || !group) fail('register <channel> <group> [batchSize]');
      const r = await httpCall('POST', P, '/channels', {
        channel, group, batchSize: size ? Number(size) : 3,
      });
      print(r);
      break;
    }
    case 'groups':
      print(await httpCall('GET', P, '/groups'));
      break;
    case 'publish': {
      const group = rest[0];
      if (!group) fail('publish <group> channel=size ...');
      const noteIdx = rest.indexOf('--note');
      const note = noteIdx >= 0 ? rest[noteIdx + 1] : undefined;
      const tokens = rest.slice(1, noteIdx >= 0 ? noteIdx : undefined).filter((t) => t !== '--note');
      const items = tokens.map((t) => {
        const [channel, size] = t.split('=');
        if (!channel || !Number.isInteger(Number(size))) fail(`参数格式错误: ${t}，应为 channel=size`);
        return { channel, toSpec: Number(size) };
      });
      if (items.length === 0) fail('至少一个 channel=size');
      print(await httpCall('POST', P, `/groups/${encodeURIComponent(group)}/publish`, { items, note }));
      break;
    }
    case 'rollback': {
      const group = rest[0];
      if (!group) fail('rollback <group>');
      print(await httpCall('POST', P, `/groups/${encodeURIComponent(group)}/rollback`, {}));
      break;
    }
    case 'pause':
      print(await httpCall('POST', P, `/groups/${encodeURIComponent(rest[0])}/pause`, { reason: rest.slice(1).join(' ') || undefined }));
      break;
    case 'resume':
      print(await httpCall('POST', P, `/groups/${encodeURIComponent(rest[0])}/resume`, {}));
      break;
    case 'progress': {
      if (rest[0]) {
        print(await httpCall('GET', P, `/batches/${Number(rest[0])}/progress`));
      } else {
        const batches = await httpCall<any[]>('GET', P, '/batches');
        const active = batches.filter(
          (b) => b.state === 'pending' || b.state === 'running' || b.state === 'paused',
        );
        const targets = active.length > 0 ? active : batches.slice(0, 1);
        if (targets.length === 0) {
          print({ message: '还没有任何批次' });
        } else {
          if (active.length === 0) process.stdout.write('（无进行中批次，显示最近一个批次）\n');
          for (const b of targets) print(await httpCall('GET', P, `/batches/${b.id}/progress`));
        }
      }
      break;
    }
    case 'send': {
      const [channel, payload] = rest;
      if (!channel || payload === undefined) fail('send <channel> <payload>');
      print(await httpCall('POST', F, `/channels/${encodeURIComponent(channel)}/records`, { payload }));
      break;
    }
    case 'send-many': {
      const [channel, countStr, prefix = 'rec'] = rest;
      const n = Number(countStr);
      if (!channel || !Number.isInteger(n)) fail('send-many <channel> <count> [prefix]');
      const seqs: number[] = [];
      for (let i = 1; i <= n; i++) {
        const r = await httpCall<{ seq: number }>(
          'POST', F, `/channels/${encodeURIComponent(channel)}/records`,
          { payload: `${prefix}-${i}` },
        );
        seqs.push(r.seq);
      }
      print({ channel, sent: n, firstSeq: seqs[0], lastSeq: seqs[seqs.length - 1] });
      break;
    }
    case 'flush':
      print(await httpCall('POST', F, `/channels/${encodeURIComponent(rest[0])}/flush`, {}));
      break;
    case 'stats': {
      const [publisher, forwarder, receiver] = await Promise.all([
        httpCall('GET', P, '/channels').catch((e) => ({ error: (e as Error).message })),
        httpCall('GET', F, '/stats').catch((e) => ({ error: (e as Error).message })),
        httpCall('GET', R, '/stats').catch((e) => ({ error: (e as Error).message })),
      ]);
      print({ publisher, forwarder, receiver });
      break;
    }
    case 'receiver-dump':
      print(await httpCall('GET', R, `/dump${rest[0] ? `?channel=${encodeURIComponent(rest[0])}` : ''}`));
      break;
    case 'doctor': {
      // 一条本地命令核对：发布端进度 vs 转发端实际版本/规格、批次状态、回退点与回退结果。
      // --wait <秒>：未收敛时轮询等待（默认只查一轮）；退出码非 0 即存在不一致。
      const waitIdx = rest.indexOf('--wait');
      const waitSec = waitIdx >= 0 ? Number(rest[waitIdx + 1] ?? 0) : 0;
      const deadline = Date.now() + Math.max(0, waitSec) * 1000;
      let report: DoctorReport | null = null;
      for (;;) {
        report = await collectDoctor();
        if (report.ok || Date.now() >= deadline) break;
        await new Promise((r) => setTimeout(r, 500));
      }
      printDoctor(report);
      process.exit(report.ok ? 0 : 2);
      break;
    }
    default:
      fail(`未知命令: ${cmd}`);
  }
}

interface DoctorCheck { name: string; ok: boolean; detail: string }
interface DoctorReport {
  ok: boolean;
  generatedAt: string;
  checks: DoctorCheck[];
  versionAlignment: { channel: string; publisherVersion: number | string; forwarderVersion: number | string; publisherSize: number | string; forwarderSize: number | string; aligned: boolean }[];
  batches: { id: number; kind: string; group: string; state: string; materialized: boolean; done: number; total: number }[];
  rollback: { channel: string; openPoints: number; latestPointSize: number | null; currentSize: number | string }[];
}

async function collectDoctor(): Promise<DoctorReport> {
  const checks: DoctorCheck[] = [];
  const add = (name: string, ok: boolean, detail = ''): void => {
    checks.push({ name, ok, detail });
  };

  // 并行拉取三端事实（任一端不可用也算失败，不伪造结果）
  const [pubChRes, fwdStatsRes, batchesRes, pointsRes] = await Promise.all([
    httpCall<any[]>('GET', P, '/channels').catch((e) => ({ __error: (e as Error).message })),
    httpCall<any>('GET', F, '/stats').catch((e) => ({ __error: (e as Error).message })),
    httpCall<any[]>('GET', P, '/batches').catch((e) => ({ __error: (e as Error).message })),
    httpCall<{ points: any[] }>('GET', P, '/rollback-points').catch((e) => ({ __error: (e as Error).message })),
  ]);

  if ('__error' in pubChRes) add('发布端在线', false, pubChRes.__error);
  else add('发布端在线', true);
  if ('__error' in fwdStatsRes) add('转发端在线', false, fwdStatsRes.__error);
  else add('转发端在线', true);
  if ('__error' in batchesRes) add('批次进度可读', false, batchesRes.__error);
  else add('批次进度可读', true);
  if ('__error' in pointsRes) add('回退点可读', false, pointsRes.__error);
  else add('回退点可读', true);

  const fwdByName = new Map<string, any>(
    '__error' in fwdStatsRes ? [] : (fwdStatsRes.channels ?? []).map((c: any) => [c.channel, c]),
  );

  // 1) 版本/规格一致性：发布端记录必须与转发端实际生效版本逐项对齐
  const versionAlignment: DoctorReport['versionAlignment'] = [];
  const pubChannels = '__error' in pubChRes ? [] : pubChRes;
  for (const c of pubChannels) {
    const f = fwdByName.get(c.channel);
    const aligned = !!f && f.specVersion === c.cur_version && f.batchSize === c.batch_size;
    versionAlignment.push({
      channel: c.channel,
      publisherVersion: c.cur_version,
      forwarderVersion: f ? f.specVersion : 'n/a',
      publisherSize: c.batch_size,
      forwarderSize: f ? f.batchSize : 'n/a',
      aligned,
    });
  }
  const allAligned = versionAlignment.length > 0 && versionAlignment.every((v) => v.aligned);
  add(
    '发布端版本/规格与转发端实际生效一致',
    allAligned,
    versionAlignment.filter((v) => !v.aligned).map((v) => `${v.channel}(pub v${v.publisherVersion}/size${v.publisherSize} vs fwd v${v.forwarderVersion}/size${v.forwarderSize})`).join('; ') || 'all aligned',
  );

  // 2) 批次进度：无卡死的活动单项（switching/pending 长期停留由 --wait 轮询兜底）
  const batchesRaw = '__error' in batchesRes ? [] : batchesRes;
  const batches: DoctorReport['batches'] = [];
  for (const b of batchesRaw.slice(0, 20)) {
    let total = 0;
    let done = 0;
    let materialized = true;
    if (b.materialized !== 0) {
      try {
        const prog = await httpCall<any>('GET', P, `/batches/${b.id}/progress`);
        total = prog.total;
        done = prog.counts.done;
      } catch {
        // 进度接口失败留给批次可读检查体现
      }
    } else {
      materialized = false;
    }
    batches.push({ id: b.id, kind: b.kind, group: b.group_name, state: b.state, materialized, done, total });
  }
  const active = batches.filter((b) => ['pending', 'running', 'paused'].includes(b.state));
  add('活动批次状态自洽（已物化批次的完成数不超总数、无 failed 批次）',
    batches.every((b) => b.done <= b.total) && !batches.some((b) => b.state === 'failed'),
    active.length ? `${active.length} active: ${active.map((b) => `#${b.id}(${b.state} ${b.done}/${b.total}${b.materialized ? '' : ', queued'})`).join(', ')}` : 'no active batches');

  // 3) 回退结果：回退点只能指向“发布前规格”；当前规格等于最新回退点规格时，该点理应已被消费
  const points = '__error' in pointsRes ? [] : pointsRes.points ?? [];
  const rollback: DoctorReport['rollback'] = [];
  let pointsSane = true;
  const detail: string[] = [];
  const byChannel = new Map<string, any[]>();
  for (const p of points) {
    const arr = byChannel.get(p.channel) ?? [];
    arr.push(p);
    byChannel.set(p.channel, arr);
  }
  for (const [channel, pts] of byChannel) {
    const f = fwdByName.get(channel);
    const latest = pts.at(-1);
    const cur = f ? f.batchSize : 'n/a';
    rollback.push({ channel, openPoints: pts.length, latestPointSize: latest?.batch_size ?? null, currentSize: cur });
    // 回退点记录的是发布前规格；若当前规格恰好等于它，说明回退已完成却漏消费点
    if (f && latest && latest.batch_size === f.batchSize) {
      pointsSane = false;
      detail.push(`${channel}: 点规格 ${latest.batch_size} 等于当前规格但回退点未消费`);
    }
  }
  add('回退点与回退结果自洽（回退后回退点已消费、无悬挂点）', pointsSane, detail.join('; ') || `${points.length} open points across ${byChannel.size} channels`);

  const ok = checks.every((c) => c.ok);
  return {
    ok,
    generatedAt: new Date().toISOString(),
    checks,
    versionAlignment,
    batches,
    rollback,
  };
}

function printDoctor(r: DoctorReport): void {
  process.stdout.write(`\ndoctor 核对报告  ${r.generatedAt}\n${'─'.repeat(60)}\n`);
  for (const c of r.checks) {
    process.stdout.write(`${c.ok ? '  ✅' : '  ❌'} ${c.name}${c.detail ? `  (${c.detail})` : ''}\n`);
  }
  process.stdout.write(`${'─'.repeat(60)}\n版本对齐（发布端 → 转发端实际）:\n`);
  for (const v of r.versionAlignment) {
    process.stdout.write(`  ${v.aligned ? '✅' : '❌'} ${v.channel}: v${v.publisherVersion}/size${v.publisherSize} → v${v.forwarderVersion}/size${v.forwarderSize}\n`);
  }
  process.stdout.write('批次进度（最近 20 个）:\n');
  for (const b of r.batches) {
    process.stdout.write(`  #${b.id} [${b.kind}] ${b.group} ${b.state}${b.materialized ? ` ${b.done}/${b.total}` : ' (排队中，未物化)'}\n`);
  }
  process.stdout.write('回退点/回退结果:\n');
  if (r.rollback.length === 0) process.stdout.write('  （无未消费回退点）\n');
  for (const x of r.rollback) {
    process.stdout.write(`  ${x.channel}: openPoints=${x.openPoints}, 最近点规格=${x.latestPointSize}, 当前转发端规格=${x.currentSize}\n`);
  }
  process.stdout.write(`${'─'.repeat(60)}\n结论: ${r.ok ? '✅ 全部一致' : '❌ 存在不一致（见上）'}\n`);
}

function print(obj: unknown): void {
  process.stdout.write(`${JSON.stringify(obj, null, 2)}\n`);
}

main().catch((e) => fail((e as Error).message));
