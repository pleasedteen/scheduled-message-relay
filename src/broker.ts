/**
 * 消息代理核心（与传输无关）：发布 / 改期 / 取消 / 开通订阅 / 领取 / 确认。
 *
 * 时间与顺序规则（实现与 README 一致）：
 *  1. 一切时间以注入的 BrokerClock 为准；生产为系统时钟，测试可用 FakeClock。
 *  2. 立即通知 effectiveAt = 受理时刻；预约必须 effectiveAt > now（严格未来）。
 *  3. 改期 / 取消的锁定条件：now < 当前 effectiveAt 才允许；
 *     now >= effectiveAt（到点，哪怕无人领取）一律拒绝。
 *  4. 投递顺序 ORDER BY (effective_at, seq)；seq 为原发布受理序号，改期不变。
 *  5. 新订阅边界 (boundaryAt, boundarySeq) 来自开通受理；
 *     可见条件 (effectiveAt, seq) > (boundaryAt, boundarySeq) 字典序，
 *     精确实现“开通后才生效 / 已到点归历史 / 同一时刻按受理顺序划界”。
 *  6. 保留期自 effectiveAt 起：now >= effectiveAt + retentionMs 即过期。
 *     续领时先把过期未确认者登记为缺口（一次性持久化上报），再返回可投递消息。
 *  7. 不使用任何定时器或启动扫描；到点 / 过期都是查询时条件，
 *     因此停机积压不影响发布与开通的前台开销。
 */
import { randomUUID } from 'node:crypto';
import type { StatementSync } from 'node:sqlite';
import {
  Store,
  mapMessageRow,
  mapScheduleRow,
  mapSubscriptionRow,
  toGapItem,
  toGapRecord,
  type MessageRow,
  type ScheduleRow,
  type SubscriptionRow,
} from './storage.ts';
import { SystemClock, type BrokerClock } from './clock.ts';
import {
  BrokerError,
  type AckResult,
  type AdjustScheduleInput,
  type ClaimResult,
  type CreateScheduleInput,
  type EnsureSubscriptionInput,
  type GapRecord,
  type MessageRecord,
  type PublishInput,
  type RescheduleInput,
  type ScheduleRecord,
  type SubscriptionRecord,
  type SubscriptionStats,
} from './types.ts';

export const DEFAULT_RETENTION_MS = 24 * 60 * 60 * 1000; // 24 小时

/** 等间隔预约的场次上限与单次领取懒物化上限（防止异常输入构造超大系列）。 */
export const MAX_SCHEDULE_COUNT = 50_000;
const MAX_MATERIALIZE_PER_CLAIM = 10_000;

const SUB_ID_PATTERN = /^[A-Za-z0-9_.-]{1,128}$/;

function clampLimit(value: unknown, fallback: number, max: number): number {
  const n = Number(value);
  if (!Number.isFinite(n) || n <= 0) return fallback;
  return Math.min(max, Math.floor(n));
}

/** 校验保留期；未提供时回落到代理默认值。 */
function resolveRetention(value: number | undefined | null, fallback: number): number {
  if (value === undefined || value === null) return fallback;
  const n = Number(value);
  if (!Number.isFinite(n) || n <= 0) {
    throw new BrokerError('VALIDATION', 'retentionMs 必须是正的有限毫秒数');
  }
  return Math.floor(n);
}

/** 解析发布时间：无时间 → 立即；effectiveAt/delayMs 二选一，预约必须严格未来。 */
function resolvePublishEffective(input: PublishInput, now: number): { effectiveAt: number; kind: 'immediate' | 'scheduled' } {
  const hasAbsolute = input.effectiveAt !== undefined && input.effectiveAt !== null;
  const hasDelay = input.delayMs !== undefined && input.delayMs !== null;
  if (hasAbsolute && hasDelay) {
    throw new BrokerError('VALIDATION', 'effectiveAt 与 delayMs 不能同时提供');
  }
  if (hasAbsolute) {
    const t = Number(input.effectiveAt);
    if (!Number.isFinite(t)) {
      throw new BrokerError('VALIDATION', 'effectiveAt 必须是 epoch 毫秒数');
    }
    if (!(t > now)) {
      throw new BrokerError('PAST_TIME', `预约生效时刻 ${t} 必须严格晚于代理当前时刻 ${now}`);
    }
    return { effectiveAt: Math.floor(t), kind: 'scheduled' };
  }
  if (hasDelay) {
    const d = Number(input.delayMs);
    if (!Number.isFinite(d) || d <= 0) {
      throw new BrokerError('VALIDATION', 'delayMs 必须是正的有限毫秒数');
    }
    return { effectiveAt: now + Math.floor(d), kind: 'scheduled' };
  }
  return { effectiveAt: now, kind: 'immediate' };
}

/** 解析改期目标：必须明确给出一个未来时刻。 */
function resolveRescheduleTarget(input: RescheduleInput, now: number): number {
  const hasAbsolute = input.effectiveAt !== undefined && input.effectiveAt !== null;
  const hasDelay = input.delayMs !== undefined && input.delayMs !== null;
  if (hasAbsolute === hasDelay) {
    throw new BrokerError('VALIDATION', '改期必须且只能提供 effectiveAt 或 delayMs 之一');
  }
  let target: number;
  if (hasAbsolute) {
    target = Number(input.effectiveAt);
    if (!Number.isFinite(target)) throw new BrokerError('VALIDATION', 'effectiveAt 必须是 epoch 毫秒数');
  } else {
    const d = Number(input.delayMs);
    if (!Number.isFinite(d) || d <= 0) throw new BrokerError('VALIDATION', 'delayMs 必须是正的有限毫秒数');
    target = now + Math.floor(d);
  }
  target = Math.floor(target);
  if (!(target > now)) {
    throw new BrokerError('PAST_TIME', `改期目标时刻 ${target} 必须严格晚于代理当前时刻 ${now}`);
  }
  return target;
}

function validateSubscriptionId(id: string): string {
  if (typeof id !== 'string' || !SUB_ID_PATTERN.test(id)) {
    throw new BrokerError('VALIDATION', '订阅 ID 需为 1–128 位字母、数字或 _ . -');
  }
  return id;
}

/** 校验等间隔预约的间隔与场次数。 */
function resolveIntervalAndCount(input: { intervalMs?: number; count?: number }): {
  intervalMs: number;
  count: number;
} {
  const interval = Number(input.intervalMs);
  if (!Number.isFinite(interval) || interval <= 0) {
    throw new BrokerError('VALIDATION', 'intervalMs 必须是正的有限毫秒数');
  }
  const count = Number(input.count);
  if (!Number.isInteger(count) || count < 1 || count > MAX_SCHEDULE_COUNT) {
    throw new BrokerError('VALIDATION', `count 必须是 1–${MAX_SCHEDULE_COUNT} 的整数`);
  }
  return { intervalMs: Math.floor(interval), count };
}

/**
 * 解析等间隔预约首场时刻：必须明确给出一个严格未来时刻
 * （语义上预约系列不存在“立即”首场）。
 */
function resolveScheduleFirstAt(input: { effectiveAt?: number; delayMs?: number }, now: number): number {
  const hasAbsolute = input.effectiveAt !== undefined && input.effectiveAt !== null;
  const hasDelay = input.delayMs !== undefined && input.delayMs !== null;
  if (hasAbsolute === hasDelay) {
    throw new BrokerError('VALIDATION', '等间隔预约必须且只能提供 effectiveAt 或 delayMs 之一来指定首场');
  }
  let firstAt: number;
  if (hasAbsolute) {
    firstAt = Number(input.effectiveAt);
    if (!Number.isFinite(firstAt)) throw new BrokerError('VALIDATION', 'effectiveAt 必须是 epoch 毫秒数');
  } else {
    const d = Number(input.delayMs);
    if (!Number.isFinite(d) || d <= 0) throw new BrokerError('VALIDATION', 'delayMs 必须是正的有限毫秒数');
    firstAt = now + Math.floor(d);
  }
  firstAt = Math.floor(firstAt);
  if (!(firstAt > now)) {
    throw new BrokerError('PAST_TIME', `首场生效时刻 ${firstAt} 必须严格晚于代理当前时刻 ${now}`);
  }
  return firstAt;
}

interface Statements {
  seqInc: StatementSync;
  seqGet: StatementSync;
  insertMessage: StatementSync;
  getMessage: StatementSync;
  rescheduleMessage: StatementSync;
  cancelMessage: StatementSync;
  insertSchedule: StatementSync;
  getSchedule: StatementSync;
  listSchedules: StatementSync;
  adjustSchedule: StatementSync;
  cancelSchedule: StatementSync;
  completeDueSchedules: StatementSync;
  materializeDueOccurrences: StatementSync;
  insertSubscription: StatementSync;
  getSubscription: StatementSync;
  listSubscriptions: StatementSync;
  insertAck: StatementSync;
  selectGapCandidates: StatementSync;
  insertGapCandidates: StatementSync;
  claimMessages: StatementSync;
  listGaps: StatementSync;
  countUnacked: StatementSync;
  countGaps: StatementSync;
  countDeliverable: StatementSync;
  countMessages: StatementSync;
  countActiveMessages: StatementSync;
  countSubscriptions: StatementSync;
  countAcks: StatementSync;
  countGapReports: StatementSync;
  countSchedules: StatementSync;
  countActiveSchedules: StatementSync;
}

export interface BrokerOptions {
  dbPath: string;
  clock?: BrokerClock;
  /** 默认保留期毫秒；缺省 24h。 */
  retentionMs?: number;
}

export interface BrokerOverview {
  now: number;
  dbPath: string;
  defaultRetentionMs: number;
  messages: number;
  activeMessages: number;
  schedules: number;
  activeSchedules: number;
  subscriptions: number;
  acks: number;
  gaps: number;
}

export class Broker {
  readonly store: Store;
  readonly clock: BrokerClock;
  readonly defaultRetentionMs: number;
  private readonly st: Statements;

  constructor(options: BrokerOptions) {
    this.store = new Store(options.dbPath);
    this.clock = options.clock ?? new SystemClock();
    this.defaultRetentionMs = resolveRetention(options.retentionMs, DEFAULT_RETENTION_MS);
    this.st = this.prepareStatements();
  }

  close(): void {
    this.store.close();
  }

  now(): number {
    return this.clock.now();
  }

  // ---------------------------------------------------------------- 发布

  publish(input: PublishInput): MessageRecord {
    if (!input || typeof input.title !== 'string' || input.title.trim() === '') {
      throw new BrokerError('VALIDATION', 'title 不能为空');
    }
    const title = input.title.trim().slice(0, 500);
    const body = typeof input.body === 'string' ? input.body.slice(0, 20_000) : '';
    const category =
      typeof input.category === 'string' && input.category.trim() !== ''
        ? input.category.trim().slice(0, 128)
        : 'general';
    const retentionMs = resolveRetention(input.retentionMs, this.defaultRetentionMs);

    // 时间与受理时刻在进入事务前由代理时钟采样；事务内只做持久化。
    const acceptedAt = this.clock.now();
    const { effectiveAt, kind } = resolvePublishEffective(input, acceptedAt);
    const id = `msg_${randomUUID()}`;
    const payloadJson = JSON.stringify(input.payload ?? null);

    return this.store.tx(() => {
      const seq = this.allocateAcceptSeq();
      this.st.insertMessage.run(
        id, seq, kind, category, title, body, payloadJson,
        acceptedAt, effectiveAt, retentionMs,
        'active', null, 0, acceptedAt,
      );
      return mapMessageRow(this.requireMessageRow(id));
    });
  }

  getMessage(id: string): MessageRecord | null {
    const row = this.st.getMessage.get(id) as MessageRow | undefined;
    return row ? mapMessageRow(row) : null;
  }

  requireMessage(id: string): MessageRecord {
    const message = this.getMessage(id);
    if (!message) throw new BrokerError('NOT_FOUND', `通知不存在: ${id}`, 404);
    return message;
  }

  listMessages(filter: { category?: string; status?: string; limit?: number } = {}): MessageRecord[] {
    const limit = clampLimit(filter.limit, 100, 1000);
    const clauses: string[] = [];
    const params: (string | number)[] = [];
    if (filter.category) {
      clauses.push('category = ?');
      params.push(filter.category);
    }
    if (filter.status === 'active' || filter.status === 'cancelled') {
      clauses.push('status = ?');
      params.push(filter.status);
    }
    const where = clauses.length > 0 ? `WHERE ${clauses.join(' AND ')}` : '';
    const sql = `SELECT * FROM messages ${where} ORDER BY seq DESC LIMIT ?`;
    params.push(limit);
    const rows = this.store.db.prepare(sql).all(...params) as unknown as MessageRow[];
    return rows.map(mapMessageRow);
  }

  // ------------------------------------------------------------ 改期 / 取消

  reschedule(id: string, input: RescheduleInput): MessageRecord {
    const now = this.clock.now();
    return this.store.tx(() => {
      const row = this.st.getMessage.get(id) as MessageRow | undefined;
      if (!row) throw new BrokerError('NOT_FOUND', `通知不存在: ${id}`, 404);
      if (row.series_id !== null) {
        throw new BrokerError(
          'VALIDATION',
          `通知 ${id} 是等间隔预约 ${row.series_id} 的场次，不能单独改期，请调整所属预约`,
        );
      }
      if (row.status === 'cancelled') {
        throw new BrokerError('CANCELLED', `通知 ${id} 已取消，不能改期`, 409);
      }
      const currentEffective = Number(row.effective_at);
      // 到点锁定：now >= effectiveAt 即不可改期，与是否被领取无关。
      if (!(now < currentEffective)) {
        throw new BrokerError(
          'DUE_LOCKED',
          `通知已到点（生效时刻 ${currentEffective}，代理当前 ${now}），到点后不可改期`,
          409,
        );
      }
      const newEffective = resolveRescheduleTarget(input, now);
      this.st.rescheduleMessage.run(newEffective, now, id);
      return mapMessageRow(this.requireMessageRow(id));
    });
  }

  cancel(id: string): MessageRecord {
    const now = this.clock.now();
    return this.store.tx(() => {
      const row = this.st.getMessage.get(id) as MessageRow | undefined;
      if (!row) throw new BrokerError('NOT_FOUND', `通知不存在: ${id}`, 404);
      if (row.series_id !== null) {
        throw new BrokerError(
          'VALIDATION',
          `通知 ${id} 是等间隔预约 ${row.series_id} 的场次，不能单独取消，请取消所属预约`,
        );
      }
      // 重复取消幂等：已经是 cancelled 直接返回现状。
      if (row.status === 'cancelled') {
        return mapMessageRow(row);
      }
      const currentEffective = Number(row.effective_at);
      if (!(now < currentEffective)) {
        throw new BrokerError(
          'DUE_LOCKED',
          `通知已到点（生效时刻 ${currentEffective}，代理当前 ${now}），到点后不可取消`,
          409,
        );
      }
      this.st.cancelMessage.run(now, now, id);
      return mapMessageRow(this.requireMessageRow(id));
    });
  }

  // ------------------------------------------------- 等间隔预约（有限场次系列）

  /**
   * 创建等间隔预约：有限个等间隔场次，首场必须严格晚于代理当前时刻。
   * 只持久化一行 schedules（不展开任何场次）；场次在领取时才懒物化。
   */
  createSchedule(input: CreateScheduleInput): ScheduleRecord {
    if (!input || typeof input.title !== 'string' || input.title.trim() === '') {
      throw new BrokerError('VALIDATION', 'title 不能为空');
    }
    const title = input.title.trim().slice(0, 500);
    const body = typeof input.body === 'string' ? input.body.slice(0, 20_000) : '';
    const category =
      typeof input.category === 'string' && input.category.trim() !== ''
        ? input.category.trim().slice(0, 128)
        : 'general';
    const retentionMs = resolveRetention(input.retentionMs, this.defaultRetentionMs);
    const { intervalMs, count } = resolveIntervalAndCount(input);

    const acceptedAt = this.clock.now();
    const firstAt = resolveScheduleFirstAt(input, acceptedAt);
    const id = `sch_${randomUUID()}`;
    const payloadJson = JSON.stringify(input.payload ?? null);

    return this.store.tx(() => {
      const seq = this.allocateAcceptSeq();
      this.st.insertSchedule.run(
        id, seq, category, title, body, payloadJson,
        acceptedAt, firstAt, intervalMs, count, retentionMs,
        'active', null, 0, acceptedAt,
      );
      return this.requireScheduleRecord(id);
    });
  }

  getSchedule(id: string): ScheduleRecord | null {
    const row = this.st.getSchedule.get(id) as ScheduleRow | undefined;
    return row ? mapScheduleRow(row, this.clock.now()) : null;
  }

  requireSchedule(id: string): ScheduleRecord {
    const schedule = this.getSchedule(id);
    if (!schedule) throw new BrokerError('NOT_FOUND', `等间隔预约不存在: ${id}`, 404);
    return schedule;
  }

  listSchedules(filter: { status?: string; limit?: number } = {}): ScheduleRecord[] {
    const limit = clampLimit(filter.limit, 100, 1000);
    const now = this.clock.now();
    let rows: ScheduleRow[];
    if (filter.status === 'active' || filter.status === 'cancelled' || filter.status === 'completed') {
      rows = this.store.db
        .prepare(`SELECT * FROM schedules WHERE status = ? ORDER BY seq DESC LIMIT ?`)
        .all(filter.status, limit) as unknown as ScheduleRow[];
    } else {
      rows = this.store.db
        .prepare(`SELECT * FROM schedules ORDER BY seq DESC LIMIT ?`)
        .all(limit) as unknown as ScheduleRow[];
    }
    return rows.map((row) => mapScheduleRow(row, now));
  }

  /**
   * 调整尚未到点的预约：只改首场与间隔，剩余次数照旧（total_count 不变）。
   * 首场已经到点（即使一场都还没被领取）即锁定，拒绝调整。
   */
  adjustSchedule(id: string, input: AdjustScheduleInput): ScheduleRecord {
    const now = this.clock.now();
    return this.store.tx(() => {
      const row = this.st.getSchedule.get(id) as ScheduleRow | undefined;
      if (!row) throw new BrokerError('NOT_FOUND', `等间隔预约不存在: ${id}`, 404);
      if (row.status === 'cancelled') {
        throw new BrokerError('CANCELLED', `预约 ${id} 已取消，不能调整`, 409);
      }
      if (row.status === 'completed') {
        throw new BrokerError('SCHEDULE_LOCKED', `预约 ${id} 的全部场次已到点，不能调整`, 409);
      }
      const currentFirst = Number(row.first_effective_at);
      // 锁定只看时钟：首场到点（now >= firstEffectiveAt）即不可调整，与是否领取无关。
      if (!(now < currentFirst)) {
        throw new BrokerError(
          'SCHEDULE_LOCKED',
          `预约首场已到点（首场时刻 ${currentFirst}，代理当前 ${now}），到点后不可调整`,
          409,
        );
      }

      const hasAbsolute = input.effectiveAt !== undefined && input.effectiveAt !== null;
      const hasDelay = input.delayMs !== undefined && input.delayMs !== null;
      if (hasAbsolute && hasDelay) {
        throw new BrokerError('VALIDATION', 'effectiveAt 与 delayMs 不能同时提供');
      }
      const hasNewFirst = hasAbsolute || hasDelay;
      const hasNewInterval = input.intervalMs !== undefined && input.intervalMs !== null;
      if (!hasNewFirst && !hasNewInterval) {
        throw new BrokerError('VALIDATION', '调整至少需要提供新的首场时间或新的 intervalMs');
      }

      const newFirst = hasNewFirst ? resolveScheduleFirstAt(input, now) : currentFirst;
      let newInterval = Number(row.interval_ms);
      if (hasNewInterval) {
        const n = Number(input.intervalMs);
        if (!Number.isFinite(n) || n <= 0) {
          throw new BrokerError('VALIDATION', 'intervalMs 必须是正的有限毫秒数');
        }
        newInterval = Math.floor(n);
      }
      this.st.adjustSchedule.run(newFirst, newInterval, now, id);
      return this.requireScheduleRecord(id);
    });
  }

  /**
   * 取消尚未到点的预约：首场到点后不可取消，已到点的场次按原计划继续处理。
   * 重复取消幂等。
   */
  cancelSchedule(id: string): ScheduleRecord {
    const now = this.clock.now();
    return this.store.tx(() => {
      const row = this.st.getSchedule.get(id) as ScheduleRow | undefined;
      if (!row) throw new BrokerError('NOT_FOUND', `等间隔预约不存在: ${id}`, 404);
      // 重复取消幂等；已全部到点（completed）则与 active 到点一样锁定。
      if (row.status === 'cancelled') {
        return mapScheduleRow(row, now);
      }
      if (row.status === 'completed') {
        throw new BrokerError('SCHEDULE_LOCKED', `预约 ${id} 的全部场次已到点，不能取消`, 409);
      }
      const currentFirst = Number(row.first_effective_at);
      if (!(now < currentFirst)) {
        throw new BrokerError(
          'SCHEDULE_LOCKED',
          `预约首场已到点（首场时刻 ${currentFirst}，代理当前 ${now}），到点后不可取消`,
          409,
        );
      }
      this.st.cancelSchedule.run(now, now, id);
      return this.requireScheduleRecord(id);
    });
  }

  // ---------------------------------------------------------------- 订阅

  ensureSubscription(input: EnsureSubscriptionInput = {}): { subscription: SubscriptionRecord; created: boolean } {
    const now = this.clock.now();
    const name = typeof input.name === 'string' ? input.name.slice(0, 200) : '';
    const clientId =
      input.id !== undefined && input.id !== null && input.id !== ''
        ? validateSubscriptionId(String(input.id))
        : null;

    return this.store.tx(() => {
      // 稳定 ID 重复开通 = 断线重连续订：返回原订阅，边界保持不变。
      if (clientId) {
        const existing = this.st.getSubscription.get(clientId) as SubscriptionRow | undefined;
        if (existing) {
          return { subscription: mapSubscriptionRow(existing), created: false };
        }
      }
      const id = clientId ?? `sub_${randomUUID()}`;
      const boundarySeq = this.allocateAcceptSeq();
      this.st.insertSubscription.run(id, name, now, boundarySeq, now);
      return {
        subscription: mapSubscriptionRow(
          this.st.getSubscription.get(id) as unknown as SubscriptionRow,
        ),
        created: true,
      };
    });
  }

  getSubscription(id: string): SubscriptionRecord | null {
    const row = this.st.getSubscription.get(id) as SubscriptionRow | undefined;
    return row ? mapSubscriptionRow(row) : null;
  }

  requireSubscription(id: string): SubscriptionRecord {
    const sub = this.getSubscription(id);
    if (!sub) throw new BrokerError('NOT_FOUND', `订阅不存在: ${id}`, 404);
    return sub;
  }

  listSubscriptions(): SubscriptionRecord[] {
    const rows = this.st.listSubscriptions.all() as unknown as SubscriptionRow[];
    return rows.map(mapSubscriptionRow);
  }

  subscriptionStats(id: string): SubscriptionStats {
    const subscription = this.requireSubscription(id);
    const now = this.clock.now();
    const unacked = Number(
      (this.st.countUnacked.get(
        subscription.boundaryAt, subscription.boundaryAt, subscription.boundarySeq, id,
      ) as { n: number | bigint }).n,
    );
    const gaps = Number((this.st.countGaps.get(id) as { n: number | bigint }).n);
    const deliverableNow = Number(
      (this.st.countDeliverable.get(
        subscription.boundaryAt, subscription.boundaryAt, subscription.boundarySeq,
        now, now, id, id,
      ) as { n: number | bigint }).n,
    );
    return { subscription, unacked, gaps, deliverableNow };
  }

  // ------------------------------------------------------------ 领取 / 确认

  /**
   * 续领 / 领取。
   * 同一事务内：先把该订阅“已过期且未确认、尚未上报”的可见通知登记为缺口并返回，
   * 再按 (effectiveAt, seq) 顺序返回仍在保留期内、到点且未确认的通知。
   */
  claim(subId: string, options: { limit?: number } = {}): ClaimResult {
    const limit = clampLimit(options.limit, 10, 200);
    const claimedAt = this.clock.now();

    return this.store.tx(() => {
      const subRow = this.st.getSubscription.get(subId) as SubscriptionRow | undefined;
      if (!subRow) throw new BrokerError('NOT_FOUND', `订阅不存在: ${subId}`, 404);
      const boundaryAt = Number(subRow.boundary_at);
      const boundarySeq = Number(subRow.boundary_seq);

      // 第零步：把所有“已到点”的等间隔预约场次懒物化为普通通知（集合式、幂等）。
      // 不物化未来场次，因此首批限量领取绝不会展开全部未过期场次；
      // 创建 / 调整 / 取消 / 重启都不做任何逐条展开，开销与场次数无关。
      this.materializeDueOccurrences(claimedAt);

      // 第一步：报告缺口。先选出本次所有“已过期且未确认、尚未上报”的可见通知，
      // 再集合式登记 gap_reports（同一事务、IMMEDIATE 锁，快照一致）。
      const gapCandidateRows = this.st.selectGapCandidates.all(
        boundaryAt, boundaryAt, boundarySeq,
        claimedAt,
        claimedAt,
        subId, subId,
      ) as unknown as MessageRow[];
      this.st.insertGapCandidates.run(subId, claimedAt,
        boundaryAt, boundaryAt, boundarySeq,
        claimedAt,
        claimedAt,
        subId, subId,
      );
      const gaps = gapCandidateRows
        .map(toGapItem)
        .sort((a, b) => a.effectiveAt - b.effectiveAt || a.seq - b.seq);

      // 第二步：投递仍在保留期内的通知，严格按生效时刻 + 原受理顺序。
      const messageRows = this.st.claimMessages.all(
        boundaryAt, boundaryAt, boundarySeq,
        claimedAt, claimedAt,
        subId, subId,
        limit,
      ) as unknown as MessageRow[];
      const messages = messageRows.map(mapMessageRow);

      return { gaps, messages, claimedAt };
    });
  }

  /** 逐条确认；幂等：重复确认返回 duplicated=true。 */
  ack(subId: string, messageId: string): AckResult {
    const ackedAt = this.clock.now();
    return this.store.tx(() => {
      const sub = this.st.getSubscription.get(subId) as SubscriptionRow | undefined;
      if (!sub) throw new BrokerError('NOT_FOUND', `订阅不存在: ${subId}`, 404);
      const msg = this.st.getMessage.get(messageId) as MessageRow | undefined;
      if (!msg) throw new BrokerError('NOT_FOUND', `通知不存在: ${messageId}`, 404);
      const result = this.st.insertAck.run(subId, messageId, ackedAt);
      return { ok: true as const, messageId, ackedAt, duplicated: Number(result.changes) === 0 };
    });
  }

  /** 某订阅已上报过的全部缺口（含历史），按投递顺序排列。 */
  listGaps(subId: string): GapRecord[] {
    this.requireSubscription(subId);
    const rows = this.st.listGaps.all(subId) as unknown as Array<MessageRow & { reported_at: number | bigint; sub_id: string }>;
    return rows.map(toGapRecord);
  }

  overview(): BrokerOverview {
    return {
      now: this.clock.now(),
      dbPath: this.store.path,
      defaultRetentionMs: this.defaultRetentionMs,
      messages: Number((this.st.countMessages.get() as { n: number | bigint }).n),
      activeMessages: Number((this.st.countActiveMessages.get() as { n: number | bigint }).n),
      schedules: Number((this.st.countSchedules.get() as { n: number | bigint }).n),
      activeSchedules: Number((this.st.countActiveSchedules.get() as { n: number | bigint }).n),
      subscriptions: Number((this.st.countSubscriptions.get() as { n: number | bigint }).n),
      acks: Number((this.st.countAcks.get() as { n: number | bigint }).n),
      gaps: Number((this.st.countGapReports.get() as { n: number | bigint }).n),
    };
  }

  // ------------------------------------------------------------- 内部 SQL

  private allocateAcceptSeq(): number {
    this.st.seqInc.run();
    const row = this.st.seqGet.get() as { seq: number | bigint } | undefined;
    return Number(row?.seq ?? 0);
  }

  private requireMessageRow(id: string): MessageRow {
    const row = this.st.getMessage.get(id) as MessageRow | undefined;
    if (!row) throw new BrokerError('NOT_FOUND', `通知不存在: ${id}`, 404);
    return row;
  }

  private requireScheduleRecord(id: string): ScheduleRecord {
    const row = this.st.getSchedule.get(id) as ScheduleRow | undefined;
    if (!row) throw new BrokerError('NOT_FOUND', `等间隔预约不存在: ${id}`, 404);
    return mapScheduleRow(row, this.clock.now());
  }

  /**
   * 懒物化：用递归 CTE 为每个 active 预约生成所有“生效时刻 <= now”的场次，
   * 以确定性 ID（schedule.id#occ-k）INSERT OR IGNORE 进 messages。
   *  - 只写到点场次，不触碰未来场次；
   *  - 幂等：重启 / 多次领取不会重复插入；
   *  - 单条集合 SQL，前台开销只与“本次新到点的场次数”有关，不随总场次增长；
   *  - 场次沿用预约 seq，同刻与单条通知按原发布受理顺序合并排序。
   * 物化后把全部场次都已到点的预约标记为 completed。
   */
  private materializeDueOccurrences(now: number): void {
    this.st.materializeDueOccurrences.run(now, MAX_MATERIALIZE_PER_CLAIM);
    this.st.completeDueSchedules.run(now);
  }

  private prepareStatements(): Statements {
    const db = this.store.db;
    return {
      seqInc: db.prepare(
        `UPDATE meta SET value = CAST(CAST(value AS INTEGER) + 1 AS TEXT) WHERE key = 'accept_seq'`,
      ),
      seqGet: db.prepare(`SELECT CAST(value AS INTEGER) AS seq FROM meta WHERE key = 'accept_seq'`),

      insertMessage: db.prepare(`
        INSERT INTO messages (
          id, seq, kind, category, title, body, payload_json,
          accepted_at, effective_at, retention_ms, status, cancelled_at,
          reschedule_count, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      `),
      getMessage: db.prepare(`SELECT * FROM messages WHERE id = ?`),
      rescheduleMessage: db.prepare(`
        UPDATE messages SET effective_at = ?, reschedule_count = reschedule_count + 1, updated_at = ?
        WHERE id = ?
      `),
      cancelMessage: db.prepare(`
        UPDATE messages SET status = 'cancelled', cancelled_at = ?, updated_at = ? WHERE id = ?
      `),

      insertSchedule: db.prepare(`
        INSERT INTO schedules (
          id, seq, category, title, body, payload_json, accepted_at,
          first_effective_at, interval_ms, total_count, retention_ms,
          status, cancelled_at, adjust_count, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      `),
      getSchedule: db.prepare(`SELECT * FROM schedules WHERE id = ?`),
      listSchedules: db.prepare(`SELECT * FROM schedules ORDER BY seq DESC`),
      adjustSchedule: db.prepare(`
        UPDATE schedules
        SET first_effective_at = ?, interval_ms = ?, adjust_count = adjust_count + 1, updated_at = ?
        WHERE id = ?
      `),
      cancelSchedule: db.prepare(`
        UPDATE schedules SET status = 'cancelled', cancelled_at = ?, updated_at = ? WHERE id = ?
      `),
      // 全部场次都已到点（最后一场 first + (total-1)*interval <= now）的 active 预约收尾为 completed。
      completeDueSchedules: db.prepare(`
        UPDATE schedules
        SET status = 'completed'
        WHERE status = 'active'
          AND first_effective_at + (total_count - 1) * interval_ms <= ?
      `),
      // 懒物化到点场次：递归 CTE 展开每个 active 预约的等间隔序列，仅取 eff <= now 的场次。
      // 确定性主键保证幂等；LIMIT 给单次领取的展开量设硬上界。
      materializeDueOccurrences: db.prepare(`
        INSERT OR IGNORE INTO messages (
          id, seq, kind, category, title, body, payload_json, accepted_at,
          effective_at, retention_ms, status, cancelled_at, reschedule_count,
          updated_at, series_id, occurrence_index
        )
        WITH RECURSIVE occ(series_id, idx, eff) AS (
          SELECT s.id, 0, s.first_effective_at
          FROM schedules s
          WHERE s.status = 'active'
          UNION ALL
          SELECT o.series_id, o.idx + 1, o.eff + s.interval_ms
          FROM occ o
          JOIN schedules s ON s.id = o.series_id
          WHERE o.idx + 1 < s.total_count
        )
        SELECT
          s.id || '#occ-' || o.idx,
          s.seq,
          'scheduled',
          s.category, s.title, s.body, s.payload_json, s.accepted_at,
          o.eff, s.retention_ms, 'active', NULL, 0,
          o.eff, s.id, o.idx
        FROM occ o
        JOIN schedules s ON s.id = o.series_id
        WHERE o.eff <= ?
        ORDER BY o.eff ASC, s.seq ASC
        LIMIT ?
      `),

      insertSubscription: db.prepare(`
        INSERT INTO subscriptions (id, name, boundary_at, boundary_seq, created_at)
        VALUES (?, ?, ?, ?, ?)
      `),
      getSubscription: db.prepare(`SELECT * FROM subscriptions WHERE id = ?`),
      listSubscriptions: db.prepare(`SELECT * FROM subscriptions ORDER BY created_at ASC, boundary_seq ASC`),

      insertAck: db.prepare(`
        INSERT OR IGNORE INTO acks (sub_id, msg_id, acked_at) VALUES (?, ?, ?)
      `),

      // 缺口候选查询（参数顺序见 claim()）。
      selectGapCandidates: db.prepare(`
        SELECT m.*
        FROM messages m
        WHERE m.status = 'active'
          AND (m.effective_at > ? OR (m.effective_at = ? AND m.seq > ?))
          AND m.effective_at <= ?
          AND m.effective_at + m.retention_ms <= ?
          AND NOT EXISTS (SELECT 1 FROM acks a WHERE a.sub_id = ? AND a.msg_id = m.id)
          AND NOT EXISTS (SELECT 1 FROM gap_reports g WHERE g.sub_id = ? AND g.msg_id = m.id)
      `),

      // 缺口登记：集合式 INSERT ... SELECT，一次处理整批积压，不逐条增长前台开销。
      insertGapCandidates: db.prepare(`
        INSERT OR IGNORE INTO gap_reports (sub_id, msg_id, reported_at)
        SELECT ?, m.id, ?
        FROM messages m
        WHERE m.status = 'active'
          AND (m.effective_at > ? OR (m.effective_at = ? AND m.seq > ?))
          AND m.effective_at <= ?
          AND m.effective_at + m.retention_ms <= ?
          AND NOT EXISTS (SELECT 1 FROM acks a WHERE a.sub_id = ? AND a.msg_id = m.id)
          AND NOT EXISTS (SELECT 1 FROM gap_reports g WHERE g.sub_id = ? AND g.msg_id = m.id)
      `),

      claimMessages: db.prepare(`
        SELECT * FROM messages m
        WHERE m.status = 'active'
          AND (m.effective_at > ? OR (m.effective_at = ? AND m.seq > ?))
          AND m.effective_at <= ?
          AND m.effective_at + m.retention_ms > ?
          AND NOT EXISTS (SELECT 1 FROM acks a WHERE a.sub_id = ? AND a.msg_id = m.id)
          AND NOT EXISTS (SELECT 1 FROM gap_reports g WHERE g.sub_id = ? AND g.msg_id = m.id)
        ORDER BY m.effective_at ASC, m.seq ASC
        LIMIT ?
      `),

      listGaps: db.prepare(`
        SELECT m.*, g.sub_id AS sub_id, g.reported_at AS reported_at
        FROM gap_reports g
        JOIN messages m ON m.id = g.msg_id
        WHERE g.sub_id = ?
        ORDER BY m.effective_at ASC, m.seq ASC
      `),

      countUnacked: db.prepare(`
        SELECT COUNT(*) AS n FROM messages m
        WHERE m.status = 'active'
          AND (m.effective_at > ? OR (m.effective_at = ? AND m.seq > ?))
          AND NOT EXISTS (SELECT 1 FROM acks a WHERE a.sub_id = ? AND a.msg_id = m.id)
      `),
      countGaps: db.prepare(`SELECT COUNT(*) AS n FROM gap_reports WHERE sub_id = ?`),
      countDeliverable: db.prepare(`
        SELECT COUNT(*) AS n FROM messages m
        WHERE m.status = 'active'
          AND (m.effective_at > ? OR (m.effective_at = ? AND m.seq > ?))
          AND m.effective_at <= ?
          AND m.effective_at + m.retention_ms > ?
          AND NOT EXISTS (SELECT 1 FROM acks a WHERE a.sub_id = ? AND a.msg_id = m.id)
          AND NOT EXISTS (SELECT 1 FROM gap_reports g WHERE g.sub_id = ? AND g.msg_id = m.id)
      `),

      countMessages: db.prepare(`SELECT COUNT(*) AS n FROM messages`),
      countActiveMessages: db.prepare(`SELECT COUNT(*) AS n FROM messages WHERE status = 'active'`),
      countSchedules: db.prepare(`SELECT COUNT(*) AS n FROM schedules`),
      countActiveSchedules: db.prepare(`SELECT COUNT(*) AS n FROM schedules WHERE status = 'active'`),
      countSubscriptions: db.prepare(`SELECT COUNT(*) AS n FROM subscriptions`),
      countAcks: db.prepare(`SELECT COUNT(*) AS n FROM acks`),
      countGapReports: db.prepare(`SELECT COUNT(*) AS n FROM gap_reports`),
    };
  }
}
