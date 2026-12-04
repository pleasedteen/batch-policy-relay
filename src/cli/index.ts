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
 *   npm run cli -- routes                              # 查看各通道接收路由与迁移单
 *   npm run cli -- migrate <channel> <targetPort> [targetId]
 *                                                      # 在线迁通道到另一个本地接收实例（自动完成栅栏/播种/切路由）
 *   npm run cli -- migrate-resume <migrationId>        # 交接途中任一端重启后，幂等续跑同一迁移单
 *   npm run cli -- stats                               # 三端状态总览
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
    case 'routes':
      print(await httpCall('GET', F, '/routes'));
      break;
    case 'migrate': {
      const [channel, targetPortStr, targetId] = rest;
      const targetPort = Number(targetPortStr);
      if (!channel || !Number.isInteger(targetPort) || targetPort <= 0) {
        fail('migrate <channel> <targetPort> [targetId]');
      }
      // 1) 建迁移单（路由不变，源端照常收包）
      const started = await httpCall<{ migration: { migration_id: string } }>(
        'POST', F, `/channels/${encodeURIComponent(channel)}/migrate`,
        { to: { id: targetId ?? `recv-${targetPort}`, port: targetPort } },
      );
      const id = started.migration.migration_id;
      process.stdout.write(`迁移单 ${id} 已创建，开始幂等交接（fence -> seed -> switch -> done）...\n`);
      // 2) 一次驱动全部步骤；任一步骤因重启失败可重复执行本命令或 POST /migrations/:id/advance
      const report = await httpCall('POST', F, `/migrations/${encodeURIComponent(id)}/advance`, {});
      print(report);
      break;
    }
    case 'migrate-resume': {
      const [migrationId] = rest;
      if (!migrationId) fail('migrate-resume <migrationId>');
      print(await httpCall('POST', F, `/migrations/${encodeURIComponent(migrationId)}/advance`, {}));
      break;
    }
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
    default:
      fail(`未知命令: ${cmd}`);
  }
}

function print(obj: unknown): void {
  process.stdout.write(`${JSON.stringify(obj, null, 2)}\n`);
}

main().catch((e) => fail((e as Error).message));
