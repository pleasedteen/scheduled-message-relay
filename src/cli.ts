#!/usr/bin/env node
/**
 * 消息代理启动入口。
 *
 * 用法：
 *   node src/cli.ts [--host 127.0.0.1] [--port 8787]
 *                   [--db data/broker.db] [--retention-ms 86400000]
 *                   [--verbose]
 *
 * 也可通过环境变量配置：HOST / PORT / BROKER_DB / BROKER_RETENTION_MS / BROKER_ACCESS_LOG。
 * 默认只监听本机回环地址；如需供局域网控制台访问，显式传 --host 0.0.0.0。
 */
import { parseArgs } from 'node:util';
import fs from 'node:fs';
import path from 'node:path';
import type { Socket } from 'node:net';
import { fileURLToPath } from 'node:url';
import { Broker, DEFAULT_RETENTION_MS } from './broker.ts';
import { createHttpServer } from './http.ts';

const here = path.dirname(fileURLToPath(import.meta.url));
const projectRoot = path.resolve(here, '..');

function resolveString(value: unknown): string | undefined {
  return typeof value === 'string' && value !== '' ? value : undefined;
}

function resolveInt(value: unknown, envName: string, fallback: number): number {
  const raw = resolveString(value) ?? process.env[envName];
  if (raw === undefined) return fallback;
  const n = Number(raw);
  return Number.isFinite(n) && n > 0 ? Math.floor(n) : fallback;
}

/** 端口允许 0（由操作系统分配随机端口，测试依赖 BROKER_READY 回传实际端口）。 */
function resolvePort(value: unknown): number {
  const raw = resolveString(value) ?? process.env.PORT;
  if (raw === undefined) return 8787;
  const n = Number(raw);
  if (!Number.isFinite(n) || n < 0 || n > 65535) return 8787;
  return Math.floor(n);
}

function main(): void {
  const { values } = parseArgs({
    options: {
      host: { type: 'string' },
      port: { type: 'string' },
      db: { type: 'string' },
      'retention-ms': { type: 'string' },
      verbose: { type: 'boolean', default: false },
      help: { type: 'boolean', default: false },
    },
    strict: false,
    allowPositionals: true,
  });

  if (values.help) {
    process.stdout.write(`展馆消息代理

用法: node src/cli.ts [选项]

选项:
  --host <addr>            监听地址（默认 127.0.0.1；环境变量 HOST）
  --port <n>               监听端口（默认 8787；环境变量 PORT；0 = 随机端口）
  --db <path>              SQLite 数据库路径（默认 <项目>/data/broker.db；BROKER_DB）
  --retention-ms <ms>      默认通知保留期毫秒（默认 86400000 = 24h；BROKER_RETENTION_MS）
  --verbose                打印每请求访问日志（环境变量 BROKER_ACCESS_LOG=1）
  -h, --help               显示本帮助
`);
    return;
  }

  const host = resolveString(values.host) ?? process.env.HOST ?? '127.0.0.1';
  const port = resolvePort(values.port);
  const dbPath =
    resolveString(values.db) ?? process.env.BROKER_DB ?? path.join(projectRoot, 'data', 'broker.db');
  const retentionMs = resolveInt(values['retention-ms'], 'BROKER_RETENTION_MS', DEFAULT_RETENTION_MS);
  const accessLog = values.verbose === true || process.env.BROKER_ACCESS_LOG === '1';

  fs.mkdirSync(path.dirname(dbPath), { recursive: true });

  const broker = new Broker({ dbPath, retentionMs });
  const server = createHttpServer(broker, { accessLog });

  server.on('error', (err) => {
    console.error('[broker] HTTP 服务监听失败:', err);
    try {
      broker.close();
    } catch {
      /* ignore */
    }
    process.exit(1);
  });

  // 跟踪活动连接，停机时主动销毁空闲 keep-alive 连接，保证快速退出。
  const connections = new Set<Socket>();
  server.on('connection', (socket) => {
    connections.add(socket);
    socket.on('close', () => connections.delete(socket));
  });

  let shuttingDown = false;
  const shutdown = (signal: string): void => {
    if (shuttingDown) return;
    shuttingDown = true;
    process.stdout.write(`\n[broker] 收到 ${signal}，正在停止 HTTP 服务并关闭数据库…\n`);
    server.close(() => {
      for (const socket of connections) socket.destroy();
      connections.clear();
      broker.close();
      process.stdout.write('[broker] 已安全停止，持久化数据已落盘。\n');
      process.exit(0);
    });
    // 兜底：长连接等导致 close 不返回时强制退出。
    setTimeout(() => {
      for (const socket of connections) socket.destroy();
      try {
        broker.close();
      } catch {
        /* ignore */
      }
      process.exit(1);
    }, 5000).unref();
  };

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('uncaughtException', (err) => {
    console.error('[broker] uncaughtException:', err);
  });
  process.on('unhandledRejection', (err) => {
    console.error('[broker] unhandledRejection:', err);
  });

  server.listen(port, host, () => {
    const address = server.address();
    const actualPort = typeof address === 'object' && address !== null ? address.port : port;
    process.stdout.write('============================================================\n');
    process.stdout.write('  展馆本地消息代理已启动\n');
    process.stdout.write(`  接口根地址: http://${host}:${actualPort}\n`);
    process.stdout.write(`  健康检查:   http://${host}:${actualPort}/health\n`);
    process.stdout.write(`  代理时钟:   http://${host}:${actualPort}/clock\n`);
    process.stdout.write(`  数据库:     ${dbPath}\n`);
    process.stdout.write(`  默认保留期: ${retentionMs} ms\n`);
    process.stdout.write('  接口说明:   README.md\n');
    process.stdout.write('------------------------------------------------------------\n');
    // 测试辅助：机器可读的就绪行。
    process.stdout.write(`BROKER_READY http://${host}:${actualPort}\n`);
    process.stdout.write('============================================================\n');
  });
}

main();
