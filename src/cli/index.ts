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
 *   npm run cli -- receiver-dump [channel]             # 接收端实际收下的记录
 *
 * 按通道迁移接收端（值班入口）：
 *   npm run cli -- migrate <channel> --to <host:port> [--from <host:port>] [--wait-ms 120000] [--no-wait]
 *   npm run cli -- migrate <channel> <host:port>       # 位置参数简写目标端点
 *   npm run cli -- migrate-status [channel]            # 查看迁移状态与核对明细
 */
import { config, parseEndpoint, endpointText } from '../common/config.ts';
import { httpCall } from '../common/http.ts';
import type { MigrationRow, VerifyDetail } from '../forwarder/migration.ts';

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
    case 'migrate': {
      const r = await runMigrate(rest);
      if (r === 0) return; // 报告已输出；main 返回后进程退出码由 process.exit 控制
      process.exit(r);
      break;
    }
    case 'migrate-status': {
      const channel = rest[0];
      const resp = await httpCall<{ migrations: MigrationRow[] }>(
        'GET', F, `/migrations${channel ? `?channel=${encodeURIComponent(channel)}` : ''}`,
      );
      for (const m of resp.migrations) printMigration(m);
      if (resp.migrations.length === 0) process.stdout.write('还没有任何迁移记录\n');
      break;
    }
    default:
      fail(`未知命令: ${cmd}`);
  }
}

/**
 * 值班迁移入口：创建迁移并轮询到终态。
 * 轮询容忍转发端重启（连接失败只重试），因此迁移中重启转发端后本命令仍能等到结果。
 */
async function runMigrate(rest: string[]): Promise<number> {
  const channel = rest[0];
  if (!channel) fail('migrate <channel> --to <host:port> [--from <host:port>]');

  const args = rest.slice(1);
  let toText: string | undefined;
  let fromText: string | undefined;
  let waitMs = 120_000;
  let noWait = false;
  for (let i = 0; i < args.length; i++) {
    const a = args[i];
    if (a === '--to') toText = args[++i];
    else if (a === '--from') fromText = args[++i];
    else if (a === '--wait-ms') waitMs = Number(args[++i]);
    else if (a === '--no-wait') noWait = true;
    else if (!a.startsWith('-') && !toText) toText = a; // 位置参数简写目标
    else fail(`无法识别的参数: ${a}`);
  }
  if (!toText) fail('必须用 --to <host:port> 指定新接收端');
  const target = parseEndpoint(toText);
  const source = fromText ? parseEndpoint(fromText) : undefined;
  if (!Number.isInteger(waitMs) || waitMs <= 0) fail('--wait-ms 必须是正整数');

  const created = await httpCall<MigrationRow>('POST', F, '/migrations', {
    channel,
    target: endpointText(target),
    ...(source ? { source: endpointText(source) } : {}),
  }, 10_000);
  process.stdout.write(
    `迁移已创建 ${created.migrationKey}：${channel} ${endpointText({ host: created.sourceHost, port: created.sourcePort })} -> ${endpointText(target)}\n`,
  );
  if (noWait) {
    print(created);
    return 0;
  }

  const deadline = Date.now() + waitMs;
  let lastPhase = created.phase;
  for (;;) {
    await new Promise((r) => setTimeout(r, 250));
    let m: MigrationRow | undefined;
    try {
      m = await httpCall<MigrationRow>('GET', F, `/migrations/${encodeURIComponent(created.migrationKey)}`, undefined, 5000);
    } catch (e) {
      // 转发端可能正在重启：迁移状态在 SQLite 里，下轮继续轮询
      process.stdout.write(`  …等待转发端状态（${(e as Error).message}）\n`);
      if (Date.now() > deadline) return timeoutExit(created.migrationKey);
      continue;
    }
    if (m.phase !== lastPhase) {
      process.stdout.write(`  阶段: ${lastPhase} -> ${m.phase}${m.error ? `（本拍错误: ${m.error}）` : ''}\n`);
      lastPhase = m.phase;
    }
    if (m.phase === 'done') {
      printMigration(m);
      process.stdout.write(`\n迁移成功：通道 ${channel} 已切换到 ${endpointText({ host: m.targetHost, port: m.targetPort })}，核对全部通过。\n`);
      return 0;
    }
    if (m.phase === 'failed') {
      process.stderr.write(`迁移失败 ${m.migrationKey}: ${m.error ?? '未知错误'}\n`);
      if (m.verifyDetail) print(m.verifyDetail);
      return 1;
    }
    if (Date.now() > deadline) return timeoutExit(m.migrationKey);
  }
}

function timeoutExit(key: string): number {
  process.stderr.write(`等待迁移 ${key} 超时；迁移仍在转发端后台基于盘上状态续跑，可用 migrate-status 查看。\n`);
  return 1;
}

function printMigration(m: MigrationRow): void {
  const lines = [
    `迁移 ${m.migrationKey}  channel=${m.channel}  phase=${m.phase}${m.verified ? '  verified=✅' : ''}`,
    `  路由: ${endpointText({ host: m.sourceHost, port: m.sourcePort })} -> ${endpointText({ host: m.targetHost, port: m.targetPort })}`,
    `  复制: 原包 ${m.copyPackets} 个 / 记录 ${m.copyRecords} 条；旧端围栏水位=${m.sourceWatermark ?? '-'}（accepted=${m.sourceAccepted ?? '-'}, packets=${m.sourcePackets ?? '-'}）`,
    `  交接作废旧在途包: ${m.cutoverSuperseded} 个（不等待旧 ACK）`,
  ];
  if (m.error) lines.push(`  最近错误: ${m.error}`);
  if (m.verifyDetail) {
    const d: VerifyDetail = m.verifyDetail;
    lines.push('  核对项:');
    for (const [name, ok] of Object.entries(d.checks)) lines.push(`    ${ok ? '✅' : '❌'} ${name}`);
    lines.push(
      `  规格版本: 旧端留痕 [${d.source.specVersions.join(',')}] / 新端 [${d.target.specVersions.join(',')}]` +
        `（当前规格 v${d.currentSpecVersion}）`,
    );
    lines.push(`  摘要: source=${d.source.digest} targetPrefix=${d.target.digest}`);
  }
  process.stdout.write(`${lines.join('\n')}\n`);
}

function print(obj: unknown): void {
  process.stdout.write(`${JSON.stringify(obj, null, 2)}\n`);
}

main().catch((e) => fail((e as Error).message));
