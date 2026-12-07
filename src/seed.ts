#!/usr/bin/env node
/**
 * 灌入自带的展馆演示数据（examples/seed-notifications.json）。
 *
 *   npm run seed              # 灌入默认 data/broker.db（已灌过则跳过）
 *   npm run seed -- --force   # 再灌一批（追加，不删数据）
 *   npm run seed:reset        # 删除旧库后重新灌入
 *   node src/seed.ts --db /tmp/xxx.db
 *
 * 种子会同时开通示例控制台订阅 console-screen-01，
 * 随后按 JSON 中的 delayMs 发布屏幕刷新 / 设备校准通知。
 */
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Broker } from './broker.ts';

const here = path.dirname(fileURLToPath(import.meta.url));
const projectRoot = path.resolve(here, '..');

interface SeedNotification {
  category?: string;
  title: string;
  body?: string;
  delayMs?: number;
  retentionMs?: number;
  payload?: unknown;
}

interface SeedSchedule {
  category?: string;
  title: string;
  body?: string;
  delayMs?: number;
  effectiveAt?: number;
  intervalMs: number;
  count: number;
  retentionMs?: number;
  payload?: unknown;
}

interface SeedFile {
  defaultRetentionMs?: number;
  subscription?: { id?: string; name?: string };
  notifications: SeedNotification[];
  schedules?: SeedSchedule[];
}

function parseArgs(argv: string[]): { db?: string; reset: boolean; force: boolean } {
  const result = { db: undefined as string | undefined, reset: false, force: false };
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--reset') result.reset = true;
    else if (arg === '--force') result.force = true;
    else if (arg === '--db') result.db = argv[++i];
    else if (arg.startsWith('--db=')) result.db = arg.slice('--db='.length);
  }
  return result;
}

function removeDatabaseFiles(dbPath: string): void {
  for (const suffix of ['', '-wal', '-shm']) {
    const target = `${dbPath}${suffix}`;
    if (fs.existsSync(target)) fs.rmSync(target, { force: true });
  }
}

function main(): void {
  const args = parseArgs(process.argv.slice(2));
  const dbPath = args.db ?? process.env.BROKER_DB ?? path.join(projectRoot, 'data', 'broker.db');
  const seedFile = JSON.parse(
    fs.readFileSync(path.join(projectRoot, 'examples', 'seed-notifications.json'), 'utf8'),
  ) as SeedFile;

  fs.mkdirSync(path.dirname(dbPath), { recursive: true });
  if (args.reset) {
    removeDatabaseFiles(dbPath);
    process.stdout.write(`[seed] 已删除旧数据库文件: ${dbPath}\n`);
  }

  const broker = new Broker({ dbPath, retentionMs: seedFile.defaultRetentionMs ?? 24 * 60 * 60 * 1000 });

  try {
    const seededRow = broker.store.db.prepare(`SELECT value FROM meta WHERE key = 'seeded'`).get() as
      | { value?: string }
      | undefined;
    if (seededRow?.value === '1' && !args.force && !args.reset) {
      process.stdout.write('[seed] 数据库已包含种子数据，跳过。如需追加请用 --force，或 npm run seed:reset。\n');
      process.stdout.write(`[seed] 当前概览: ${JSON.stringify(broker.overview())}\n`);
      return;
    }

    const subId = seedFile.subscription?.id ?? 'console-screen-01';
    const sub = broker.ensureSubscription({ id: subId, name: seedFile.subscription?.name ?? '演示控制台' });
    process.stdout.write(`[seed] 订阅就绪: ${sub.subscription.id} (created=${sub.created}, boundarySeq=${sub.subscription.boundarySeq})\n`);

    const now = broker.now();
    let index = 0;
    for (const n of seedFile.notifications) {
      index += 1;
      const message = broker.publish({
        category: n.category ?? 'general',
        title: n.title,
        body: n.body,
        payload: n.payload,
        delayMs: typeof n.delayMs === 'number' ? n.delayMs : index * 5000,
        retentionMs: n.retentionMs,
      });
      const delay = message.effectiveAt - now;
      process.stdout.write(
        `[seed] ${String(index).padStart(2, '0')} ${message.kind.padEnd(9)} ` +
          `+${String(delay).padStart(6)}ms seq=${String(message.seq).padStart(3)} ` +
          `${message.category.padEnd(20)} ${message.id}  ${message.title}\n`,
      );
    }

    broker.store.db
      .prepare(`UPDATE meta SET value = '1' WHERE key = 'seeded'`)
      .run();

    // 等间隔预约：只写 schedules 一行，场次在控制台领取时才懒物化。
    let scheduleCount = 0;
    for (const s of seedFile.schedules ?? []) {
      scheduleCount += 1;
      const schedule = broker.createSchedule({
        category: s.category ?? 'general',
        title: s.title,
        body: s.body,
        payload: s.payload,
        delayMs: s.delayMs,
        effectiveAt: s.effectiveAt,
        intervalMs: s.intervalMs,
        count: s.count,
        retentionMs: s.retentionMs,
      });
      process.stdout.write(
        `[seed] SCH 首场+${String(schedule.firstEffectiveAt - now).padStart(6)}ms ` +
          `间隔=${String(schedule.intervalMs).padStart(6)}ms 场次=${String(schedule.totalCount).padStart(3)} ` +
          `seq=${String(schedule.seq).padStart(3)} ${schedule.id}  ${schedule.title}\n`,
      );
    }

    process.stdout.write('------------------------------------------------------------\n');
    process.stdout.write(
      `[seed] 完成：${seedFile.notifications.length} 条通知、${scheduleCount} 条等间隔预约已持久化到 ${dbPath}\n`,
    );
    process.stdout.write('[seed] 下一步：\n');
    process.stdout.write('       npm start              # 启动代理（默认 127.0.0.1:8787）\n');
    process.stdout.write('       npm run demo:console   # 启动示例控制台领取并逐条确认\n');
  } finally {
    broker.close();
  }
}

main();
