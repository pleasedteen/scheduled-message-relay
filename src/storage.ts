/**
 * SQLite 持久化层（Node 内置 node:sqlite，同步 API）。
 *
 * 设计要点（对应性能与重启要求）：
 *  - 不维护任何“到点任务表”，也不在启动时扫描/批量翻转预约状态；
 *    “是否到点 / 是否过期”全部在领取查询中用索引范围条件即时计算，
 *    因此停机期间积压多少到点预约，都不会增加启动、发布、开通订阅的开销。
 *  - 所有受理类写操作（发布 / 开通 / 改期 / 取消 / 确认 / 缺口上报）
 *    都在单个 IMMEDIATE 事务内完成并落盘，进程重启后结果依然有效。
 *  - WAL + synchronous=NORMAL：本地单进程代理下兼顾持久化与吞吐；
 *    每次事务提交即持久化（WAL 下提交已写入 WAL 并 fsync）。
 */
import { DatabaseSync } from 'node:sqlite';
import type { MessageRecord, SubscriptionRecord, GapItem, GapRecord, ScheduleRecord } from './types.ts';

export const SCHEMA_SQL = `
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA busy_timeout = 5000;
PRAGMA foreign_keys = ON;

-- 全局元数据：accept_seq 为所有“受理事件”（发布、新订阅开通、预约创建）共享的单调序号。
CREATE TABLE IF NOT EXISTS meta (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
INSERT OR IGNORE INTO meta(key, value) VALUES ('accept_seq', '0');
INSERT OR IGNORE INTO meta(key, value) VALUES ('seeded', '0');

-- 通知主表。seq 是“原发布受理顺序”，改期时 effective_at 改变但 seq 不变。
-- 等间隔预约的场次也落在本表：它们共用所属预约的 seq（同刻按受理顺序排序），
-- 因此 seq 不再要求全表 UNIQUE（独立通知仍各自唯一）。
CREATE TABLE IF NOT EXISTS messages (
  id               TEXT PRIMARY KEY,
  seq              INTEGER NOT NULL,
  kind             TEXT NOT NULL CHECK (kind IN ('immediate','scheduled')),
  category         TEXT NOT NULL DEFAULT 'general',
  title            TEXT NOT NULL,
  body             TEXT NOT NULL DEFAULT '',
  payload_json     TEXT NOT NULL DEFAULT 'null',
  accepted_at      INTEGER NOT NULL,
  effective_at     INTEGER NOT NULL,
  retention_ms     INTEGER NOT NULL,
  status           TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active','cancelled')),
  cancelled_at     INTEGER,
  reschedule_count INTEGER NOT NULL DEFAULT 0,
  updated_at       INTEGER NOT NULL,
  series_id        TEXT,
  occurrence_index INTEGER
);

-- 投递主排序索引：生效时刻 + 原受理顺序。
CREATE INDEX IF NOT EXISTS idx_messages_effective_seq
  ON messages(effective_at, seq);

-- 等间隔预约（有限场次系列）：一行紧凑表示整组场次，
-- 到点的场次在领取时才用递归 CTE 懒物化进 messages，不在创建/重启时逐条展开。
CREATE TABLE IF NOT EXISTS schedules (
  id                TEXT PRIMARY KEY,
  seq               INTEGER NOT NULL,
  category          TEXT NOT NULL DEFAULT 'general',
  title             TEXT NOT NULL,
  body              TEXT NOT NULL DEFAULT '',
  payload_json      TEXT NOT NULL DEFAULT 'null',
  accepted_at       INTEGER NOT NULL,
  first_effective_at INTEGER NOT NULL,
  interval_ms       INTEGER NOT NULL,
  total_count       INTEGER NOT NULL,
  retention_ms      INTEGER NOT NULL,
  status            TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active','cancelled','completed')),
  cancelled_at      INTEGER,
  adjust_count      INTEGER NOT NULL DEFAULT 0,
  updated_at        INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_schedules_status_first ON schedules(status, first_effective_at);

-- 订阅表：boundary_* 是开通时刻的划界键。
CREATE TABLE IF NOT EXISTS subscriptions (
  id            TEXT PRIMARY KEY,
  name          TEXT NOT NULL DEFAULT '',
  boundary_at   INTEGER NOT NULL,
  boundary_seq  INTEGER NOT NULL,
  created_at    INTEGER NOT NULL
);

-- 逐条确认记录：(订阅, 通知) 主键保证幂等。
CREATE TABLE IF NOT EXISTS acks (
  sub_id    TEXT NOT NULL REFERENCES subscriptions(id) ON DELETE CASCADE,
  msg_id    TEXT NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
  acked_at  INTEGER NOT NULL,
  PRIMARY KEY (sub_id, msg_id)
);
CREATE INDEX IF NOT EXISTS idx_acks_msg ON acks(msg_id);

-- 缺口上报记录：某订阅某次续领时发现的已过期未确认通知，只报告一次。
CREATE TABLE IF NOT EXISTS gap_reports (
  sub_id       TEXT NOT NULL REFERENCES subscriptions(id) ON DELETE CASCADE,
  msg_id       TEXT NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
  reported_at  INTEGER NOT NULL,
  PRIMARY KEY (sub_id, msg_id)
);
CREATE INDEX IF NOT EXISTS idx_gap_reports_msg ON gap_reports(msg_id);
`;

/**
 * 旧库结构升级（CREATE TABLE IF NOT EXISTS 不会改已有表）：
 *  - 早期 messages.seq 带 UNIQUE 约束，系列场次需要共用 seq，重建为普通索引；
 *  - 补齐系列场次列 series_id / occurrence_index。
 * 整个升级在单事务内完成；已是新结构的库全部为 no-op。
 */
function migrateSchema(db: DatabaseSync): void {
  const cols = db.prepare(`PRAGMA table_info(messages)`).all() as Array<{ name: string }>;
  const colNames = new Set(cols.map((c) => c.name));
  const needsSeriesCols = !colNames.has('series_id') || !colNames.has('occurrence_index');
  const indexList = db.prepare(`PRAGMA index_list(messages)`).all() as Array<{ name: string; unique: number }>;
  const uniqueSeqIndex = indexList.find((idx) => idx.unique === 1 && idx.name.startsWith('sqlite_autoindex_messages'));

  if (!needsSeriesCols && !uniqueSeqIndex) return;

  db.exec('PRAGMA foreign_keys = OFF');
  try {
    db.exec('BEGIN IMMEDIATE');
    try {
      if (uniqueSeqIndex) {
        db.exec(`
          CREATE TABLE messages_new (
            id               TEXT PRIMARY KEY,
            seq              INTEGER NOT NULL,
            kind             TEXT NOT NULL CHECK (kind IN ('immediate','scheduled')),
            category         TEXT NOT NULL DEFAULT 'general',
            title            TEXT NOT NULL,
            body             TEXT NOT NULL DEFAULT '',
            payload_json     TEXT NOT NULL DEFAULT 'null',
            accepted_at      INTEGER NOT NULL,
            effective_at     INTEGER NOT NULL,
            retention_ms     INTEGER NOT NULL,
            status           TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active','cancelled')),
            cancelled_at     INTEGER,
            reschedule_count INTEGER NOT NULL DEFAULT 0,
            updated_at       INTEGER NOT NULL,
            series_id        TEXT,
            occurrence_index INTEGER
          );
          INSERT INTO messages_new (
            id, seq, kind, category, title, body, payload_json, accepted_at,
            effective_at, retention_ms, status, cancelled_at, reschedule_count, updated_at
          )
          SELECT id, seq, kind, category, title, body, payload_json, accepted_at,
                 effective_at, retention_ms, status, cancelled_at, reschedule_count, updated_at
          FROM messages;
          DROP TABLE messages;
          ALTER TABLE messages_new RENAME TO messages;
        `);
      } else if (!colNames.has('series_id')) {
        db.exec(`ALTER TABLE messages ADD COLUMN series_id TEXT`);
        if (!colNames.has('occurrence_index')) {
          db.exec(`ALTER TABLE messages ADD COLUMN occurrence_index INTEGER`);
        }
      } else if (!colNames.has('occurrence_index')) {
        db.exec(`ALTER TABLE messages ADD COLUMN occurrence_index INTEGER`);
      }
      db.exec(`CREATE INDEX IF NOT EXISTS idx_messages_effective_seq ON messages(effective_at, seq)`);
      db.exec('COMMIT');
    } catch (err) {
      try {
        db.exec('ROLLBACK');
      } catch {
        /* ignore */
      }
      throw err;
    }
  } finally {
    db.exec('PRAGMA foreign_keys = ON');
  }
}

export interface MessageRow {
  id: string;
  seq: number;
  kind: string;
  category: string;
  title: string;
  body: string;
  payload_json: string;
  accepted_at: number | bigint;
  effective_at: number | bigint;
  retention_ms: number | bigint;
  status: string;
  cancelled_at: number | bigint | null;
  reschedule_count: number | bigint;
  updated_at: number | bigint;
  series_id: string | null;
  occurrence_index: number | bigint | null;
}

export interface ScheduleRow {
  id: string;
  seq: number | bigint;
  category: string;
  title: string;
  body: string;
  payload_json: string;
  accepted_at: number | bigint;
  first_effective_at: number | bigint;
  interval_ms: number | bigint;
  total_count: number | bigint;
  retention_ms: number | bigint;
  status: string;
  cancelled_at: number | bigint | null;
  adjust_count: number | bigint;
  updated_at: number | bigint;
}

export interface SubscriptionRow {
  id: string;
  name: string;
  boundary_at: number | bigint;
  boundary_seq: number | bigint;
  created_at: number | bigint;
}

export function mapMessageRow(row: MessageRow): MessageRecord {
  let payload: unknown = null;
  try {
    payload = JSON.parse(row.payload_json);
  } catch {
    payload = null;
  }
  return {
    id: row.id,
    seq: Number(row.seq),
    kind: row.kind as MessageRecord['kind'],
    category: row.category,
    title: row.title,
    body: row.body,
    payload,
    acceptedAt: Number(row.accepted_at),
    effectiveAt: Number(row.effective_at),
    retentionMs: Number(row.retention_ms),
    status: row.status as MessageRecord['status'],
    cancelledAt: row.cancelled_at === null ? null : Number(row.cancelled_at),
    rescheduleCount: Number(row.reschedule_count),
    updatedAt: Number(row.updated_at),
    seriesId: row.series_id ?? null,
    occurrenceIndex: row.occurrence_index === null || row.occurrence_index === undefined
      ? null
      : Number(row.occurrence_index),
  };
}

/** 把预约行映射为对外记录，并按当前参数计算物化进度 / 剩余场次 / 下一个到点时刻。 */
export function mapScheduleRow(row: ScheduleRow, now: number): ScheduleRecord {
  let payload: unknown = null;
  try {
    payload = JSON.parse(row.payload_json);
  } catch {
    payload = null;
  }
  const firstAt = Number(row.first_effective_at);
  const intervalMs = Number(row.interval_ms);
  const total = Number(row.total_count);
  const status = row.status as ScheduleRecord['status'];

  // 已到点场次数：首个下标 k 满足 firstAt + k*interval <= now，即 floor((now-firstAt)/interval)+1，夹在 [0,total]。
  let materializedCount = 0;
  if (status === 'active' && now >= firstAt) {
    materializedCount = Math.min(total, Math.floor((now - firstAt) / intervalMs) + 1);
  } else if (status !== 'active') {
    materializedCount = total;
  }
  const remainingCount = status === 'active' ? total - materializedCount : 0;
  let nextDueAt: number | null = null;
  if (status === 'active' && materializedCount < total) {
    nextDueAt = firstAt + materializedCount * intervalMs;
  }

  return {
    id: row.id,
    seq: Number(row.seq),
    category: row.category,
    title: row.title,
    body: row.body,
    payload,
    acceptedAt: Number(row.accepted_at),
    firstEffectiveAt: firstAt,
    intervalMs,
    totalCount: total,
    retentionMs: Number(row.retention_ms),
    status,
    cancelledAt: row.cancelled_at === null ? null : Number(row.cancelled_at),
    adjustCount: Number(row.adjust_count),
    updatedAt: Number(row.updated_at),
    materializedCount,
    remainingCount,
    nextDueAt,
  };
}

export function mapSubscriptionRow(row: SubscriptionRow): SubscriptionRecord {
  return {
    id: row.id,
    name: row.name,
    boundaryAt: Number(row.boundary_at),
    boundarySeq: Number(row.boundary_seq),
    createdAt: Number(row.created_at),
  };
}

/** 把消息行映射为缺口项（过期时刻由生效时刻 + 保留期得出）。 */
export function toGapItem(row: MessageRow): GapItem {
  const effectiveAt = Number(row.effective_at);
  return {
    id: row.id,
    seq: Number(row.seq),
    category: row.category,
    title: row.title,
    effectiveAt,
    expiredAt: effectiveAt + Number(row.retention_ms),
  };
}

export function toGapRecord(row: MessageRow & { reported_at: number | bigint; sub_id: string }): GapRecord {
  return { ...toGapItem(row), subscriptionId: row.sub_id, reportedAt: Number(row.reported_at) };
}

export class Store {
  readonly db: DatabaseSync;
  readonly path: string;

  constructor(path: string) {
    this.path = path;
    // timeout 让并发写在遇到锁时短暂等待而不是立刻 SQLITE_BUSY。
    this.db = new DatabaseSync(path, { timeout: 5000 });
    this.db.exec(SCHEMA_SQL);
    migrateSchema(this.db);
  }

  close(): void {
    try {
      this.db.close();
    } catch {
      /* 已关闭则忽略 */
    }
  }

  /**
   * 在单个 IMMEDIATE 事务中执行 fn。
   * node:sqlite 全部为同步调用，且 Broker 的每个公开方法只开一个事务、
   * 事务体内没有任何 await，因此 Node 单线程下事务不会被其它请求穿插。
   */
  tx<T>(fn: () => T): T {
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const result = fn();
      this.db.exec('COMMIT');
      return result;
    } catch (err) {
      try {
        this.db.exec('ROLLBACK');
      } catch {
        /* 连接已失效等情况下忽略回滚错误 */
      }
      throw err;
    }
  }
}
