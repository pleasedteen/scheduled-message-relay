/**
 * 核心代理语义测试（进程内 + FakeClock，确定性、无真实等待）：
 *  - 代理时钟 / 立即生效 / 预约必须未来
 *  - (effectiveAt, seq) 排序与订阅开通边界（含同一时刻受理顺序划界）
 *  - 取消 / 改期的到点锁定与持久规则
 *  - 按序领取、逐条确认、幂等、订阅隔离、断线续领
 *  - 保留期与缺口优先报告
 *  - 重启持久化、序号连续、边界不变
 *  - 停机积压性能：发布 / 开通开销不随到点积压增长
 *  - 大规模缺口一次性上报
 */
import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import path from 'node:path';
import { performance } from 'node:perf_hooks';
import { Broker } from '../src/broker.ts';
import { FakeClock } from '../src/clock.ts';
import { BrokerError } from '../src/types.ts';
import { makeTempDir, rmrf } from './helpers.ts';

const RETENTION_FOREVER = 10 ** 12;

let dir: string;

before(() => {
  dir = makeTempDir('eb-broker-');
});

after(() => {
  rmrf(dir);
});

interface Harness {
  broker: Broker;
  clock: FakeClock;
  dbPath: string;
}

function openBroker(name: string, start = 0, retentionMs = RETENTION_FOREVER): Harness {
  const dbPath = path.join(dir, `${name}.db`);
  const clock = new FakeClock(start);
  const broker = new Broker({ dbPath, clock, retentionMs });
  return { broker, clock, dbPath };
}

function assertBrokerCode(fn: () => unknown, code: string): void {
  try {
    fn();
  } catch (err) {
    assert.ok(err instanceof BrokerError, `期望 BrokerError(${code})，实际 ${String(err)}`);
    assert.equal((err as BrokerError).code, code);
    return;
  }
  assert.fail(`期望抛出 ${code}，但未抛出`);
}

function avg(values: number[]): number {
  return values.reduce((a, b) => a + b, 0) / values.length;
}

// ---------------------------------------------------------------- 时钟与发布

test('代理时钟为准：立即通知在受理时刻生效，序号为全局受理顺序', () => {
  const h = openBroker('immediate');
  h.clock.set(5000);
  const sub = h.broker.ensureSubscription({ id: 's1' });
  assert.equal(sub.subscription.boundaryAt, 5000);
  assert.equal(sub.subscription.boundarySeq, 1);

  const msg = h.broker.publish({ title: '立即刷新' });
  assert.equal(msg.kind, 'immediate');
  assert.equal(msg.acceptedAt, 5000);
  assert.equal(msg.effectiveAt, 5000);
  assert.equal(msg.seq, 2);

  const claim = h.broker.claim('s1', { limit: 10 });
  assert.deepEqual(claim.messages.map((m) => m.id), [msg.id]);
  assert.equal(claim.claimedAt, 5000);
  h.broker.close();
});

test('预约只能设在未来：相等/过去时刻与非法延迟均被拒绝且不占序号', () => {
  const h = openBroker('schedule-validation');
  h.clock.set(10_000);

  assertBrokerCode(() => h.broker.publish({ title: 'x', effectiveAt: 10_000 }), 'PAST_TIME');
  assertBrokerCode(() => h.broker.publish({ title: 'x', effectiveAt: 9_999 }), 'PAST_TIME');
  assertBrokerCode(() => h.broker.publish({ title: 'x', delayMs: 0 }), 'VALIDATION');
  assertBrokerCode(() => h.broker.publish({ title: 'x', delayMs: -10 }), 'VALIDATION');
  assertBrokerCode(
    () => h.broker.publish({ title: 'x', effectiveAt: 20_000, delayMs: 100 }),
    'VALIDATION',
  );
  assertBrokerCode(() => h.broker.publish({ title: '' }), 'VALIDATION');

  const absolute = h.broker.publish({ title: '绝对时刻预约', effectiveAt: 10_001 });
  assert.equal(absolute.kind, 'scheduled');
  assert.equal(absolute.effectiveAt, 10_001);
  assert.equal(absolute.seq, 1); // 失败的发布全部回滚，未消耗序号

  const delay = h.broker.publish({ title: '延迟预约', delayMs: 500 });
  assert.equal(delay.effectiveAt, 10_500);
  assert.equal(delay.seq, 2);

  // 到点之前不可领取
  h.clock.set(10_100);
  const early = h.broker.claim(
    h.broker.ensureSubscription({ id: 'late-sub' }).subscription.id,
    { limit: 10 },
  );
  assert.equal(early.messages.length, 0);
  h.broker.close();
});

// ------------------------------------------------- 排序与订阅开通边界（核心）

test('投递按生效时刻排序、同刻按原发布受理顺序；开通边界按受理顺序划界', () => {
  const h = openBroker('ordering-boundary');
  const b = h.broker;
  const c = h.clock;

  // t=0：先开通 S1（受理 seq1），同一时刻再受理立即发布 P1（seq2）→ S1 收到。
  c.set(0);
  const s1 = b.ensureSubscription({ id: 's1' }).subscription;
  assert.equal(s1.boundarySeq, 1);
  const p1 = b.publish({ title: 'P1 开通后同刻发布' });
  assert.equal(p1.effectiveAt, 0);
  assert.equal(p1.seq, 2);

  // t=100：先发布 Q（seq3），同一时刻再开通 S2（boundary seq4）→ Q 对 S2 是历史。
  c.set(100);
  const q = b.publish({ title: 'Q 早于 S2 开通' });
  assert.equal(q.seq, 3);
  const s2 = b.ensureSubscription({ id: 's2' }).subscription;
  assert.equal(s2.boundaryAt, 100);
  assert.equal(s2.boundarySeq, 4);

  // t=200：发布 F，预约到 500（早于 S3 开通但尚未到点）。
  c.set(200);
  const f = b.publish({ title: 'F 早前预约未到点', effectiveAt: 500 });
  assert.equal(f.seq, 5);

  // t=300 开通 S3：F(500) 晚于边界 → 未来会收到；此刻未到点，领取为空。
  c.set(300);
  b.ensureSubscription({ id: 's3' });
  assert.deepEqual(b.claim('s3', { limit: 10 }).messages, []);

  // t=399 发布 D，生效时刻恰好 400。
  c.set(399);
  const d = b.publish({ title: 'D 恰在 S4 开通时到点', effectiveAt: 400 });
  assert.equal(d.seq, 7);

  // t=400 开通 S4：D 的排序键 (400,7) < 边界 (400,8) → 归入历史。
  c.set(400);
  b.ensureSubscription({ id: 's4' });
  const s4Early = b.claim('s4', { limit: 10 });
  assert.deepEqual(s4Early.messages, []);
  assert.deepEqual(s4Early.gaps, []);

  // t=500：S3 边界在 300，D(400) 与 F(500) 都在边界之后，按生效顺序为 D、F；
  // S4 边界在 400 且与 D 同刻、受理序号更大，D 被划在界外，只收到 F。
  c.set(500);
  assert.deepEqual(b.claim('s3', { limit: 10 }).messages.map((m) => m.id), [d.id, f.id]);
  assert.deepEqual(b.claim('s4', { limit: 10 }).messages.map((m) => m.id), [f.id]);

  // 同一生效时刻 1000 的三条通知：A(seq9)、B(seq10)、C 原预约 2000(seq11) 后改期到 1000。
  c.set(600);
  const ma = b.publish({ title: 'M-A', effectiveAt: 1000 });
  c.set(610);
  const mb = b.publish({ title: 'M-B', effectiveAt: 1000 });
  c.set(620);
  const mc = b.publish({ title: 'M-C 原 2000', effectiveAt: 2000 });
  assert.equal(ma.seq, 9);
  assert.equal(mb.seq, 10);
  assert.equal(mc.seq, 11);

  // t=700 改期 C 到 1000（当前 700 < 原生效 2000，目标 1000 > 700，合法）；seq 不变。
  c.set(700);
  const mcUpdated = b.reschedule(mc.id, { effectiveAt: 1000 });
  assert.equal(mcUpdated.effectiveAt, 1000);
  assert.equal(mcUpdated.seq, 11);
  assert.equal(mcUpdated.rescheduleCount, 1);

  // t=1000：所有通知到点，验证三个订阅各自的完整有序流。
  c.set(1000);

  const s1Flow = b.claim('s1', { limit: 50 }).messages.map((m) => m.id);
  assert.deepEqual(s1Flow, [p1.id, q.id, d.id, f.id, ma.id, mb.id, mc.id]);

  // S2 边界 (100,4)：Q(100,3) 被划在界外；D(400) 与 F(500) 按生效时间在前。
  const s2Flow = b.claim('s2', { limit: 50 }).messages.map((m) => m.id);
  assert.deepEqual(s2Flow, [d.id, f.id, ma.id, mb.id, mc.id]);
  assert.ok(!s2Flow.includes(q.id));

  // S4 边界 (400,8)：D(400,7) 界外；F 与同刻 trio 按 seq 排列。
  const s4Flow = b.claim('s4', { limit: 50 }).messages.map((m) => m.id);
  assert.deepEqual(s4Flow, [f.id, ma.id, mb.id, mc.id]);
  assert.ok(!s4Flow.includes(d.id));

  // 返回结果自身确实按 (effectiveAt, seq) 有序。
  const ordered = b.claim('s1', { limit: 50 }).messages;
  const keys = ordered.map((m) => [m.effectiveAt, m.seq]);
  for (let i = 1; i < keys.length; i++) {
    assert.ok(
      keys[i - 1][0] < keys[i][0] ||
        (keys[i - 1][0] === keys[i][0] && keys[i - 1][1] < keys[i][1]),
      `顺序错误 at ${i}: ${JSON.stringify(keys[i - 1])} -> ${JSON.stringify(keys[i])}`,
    );
  }

  b.close();
});

// ---------------------------------------------------------------- 取消 / 改期锁定

test('到点前可取消/改期；到点后即使无人领取也锁定；目标必须是未来', () => {
  const h = openBroker('lock');
  const b = h.broker;
  const c = h.clock;

  c.set(0);
  const cancelable = b.publish({ title: '可取消', effectiveAt: 1000 });
  c.set(999);
  const cancelled = b.cancel(cancelable.id);
  assert.equal(cancelled.status, 'cancelled');
  assert.equal(cancelled.cancelledAt, 999);
  // 重复取消幂等
  assert.equal(b.cancel(cancelable.id).status, 'cancelled');
  assertBrokerCode(() => b.reschedule(cancelable.id, { effectiveAt: 1200 }), 'CANCELLED');

  c.set(100);
  const due = b.publish({ title: '到点锁定', effectiveAt: 500 });
  c.set(500); // 恰好到点
  assertBrokerCode(() => b.cancel(due.id), 'DUE_LOCKED');
  assertBrokerCode(() => b.reschedule(due.id, { effectiveAt: 600 }), 'DUE_LOCKED');
  assert.equal(b.getMessage(due.id)?.effectiveAt, 500);
  assert.equal(b.getMessage(due.id)?.status, 'active');

  c.set(499);
  const movable = b.publish({ title: '可改期', effectiveAt: 1000 });
  b.reschedule(movable.id, { effectiveAt: 800 }); // 499 < 1000 原时刻；目标 800 > 499
  assert.equal(b.getMessage(movable.id)?.effectiveAt, 800);
  c.set(799);
  b.reschedule(movable.id, { delayMs: 100 }); // → 899
  assert.equal(b.getMessage(movable.id)?.effectiveAt, 899);
  c.set(899); // 恰好到点
  assertBrokerCode(() => b.reschedule(movable.id, { delayMs: 10 }), 'DUE_LOCKED');

  c.set(50);
  const targetCheck = b.publish({ title: '目标校验', effectiveAt: 1000 });
  assertBrokerCode(() => b.reschedule(targetCheck.id, { effectiveAt: 40 }), 'PAST_TIME');
  assertBrokerCode(() => b.reschedule(targetCheck.id, { delayMs: -5 }), 'VALIDATION');
  assertBrokerCode(() => b.reschedule(targetCheck.id, {}), 'VALIDATION');
  assert.equal(b.getMessage(targetCheck.id)?.effectiveAt, 1000);
  assert.equal(b.getMessage(targetCheck.id)?.rescheduleCount, 0);

  // 已取消的通知不会投递给任何订阅
  c.set(0);
  b.ensureSubscription({ id: 'cancel-watcher' });
  c.set(50);
  const doomed = b.publish({ title: '稍后取消', effectiveAt: 200 });
  c.set(100);
  b.cancel(doomed.id);
  c.set(300);
  const claim = b.claim('cancel-watcher', { limit: 50 });
  assert.ok(!claim.messages.some((m) => m.id === doomed.id));

  assertBrokerCode(() => b.cancel('msg_does_not_exist'), 'NOT_FOUND');
  assertBrokerCode(() => b.reschedule('msg_does_not_exist', { delayMs: 100 }), 'NOT_FOUND');
  b.close();
});

// ------------------------------------------------------- 领取 / 确认 / 隔离

test('按序领取、逐条确认、幂等确认、订阅间隔离、未确认可续领', () => {
  const h = openBroker('ack-flow');
  const b = h.broker;
  h.clock.set(0);

  b.ensureSubscription({ id: 'A' });
  b.ensureSubscription({ id: 'B' });
  const ids: string[] = [];
  for (let i = 0; i < 5; i++) ids.push(b.publish({ title: `n${i}` }).id);

  // A 第一批只领 2 条，顺序正确
  const first = b.claim('A', { limit: 2 });
  assert.deepEqual(first.messages.map((m) => m.id), [ids[0], ids[1]]);

  // 只确认第一条；续领时第二条仍在最前
  const ack1 = b.ack('A', ids[0]);
  assert.equal(ack1.duplicated, false);
  const second = b.claim('A', { limit: 10 });
  assert.deepEqual(second.messages.map((m) => m.id), [ids[1], ids[2], ids[3], ids[4]]);

  b.ack('A', ids[1]);
  assert.deepEqual(b.claim('A', { limit: 10 }).messages.map((m) => m.id), [ids[2], ids[3], ids[4]]);

  // 逐条确认到空；重复确认幂等
  for (const id of [ids[2], ids[3], ids[4]]) b.ack('A', id);
  const dup = b.ack('A', ids[2]);
  assert.equal(dup.duplicated, true);
  assert.deepEqual(b.claim('A', { limit: 10 }).messages, []);

  // B 完全独立：5 条都还在
  assert.deepEqual(b.claim('B', { limit: 10 }).messages.map((m) => m.id), ids);
  for (const id of ids) b.ack('B', id);
  assert.deepEqual(b.claim('B', { limit: 10 }).messages, []);

  assertBrokerCode(() => b.ack('A', 'msg_nope'), 'NOT_FOUND');
  assertBrokerCode(() => b.claim('sub_nope'), 'NOT_FOUND');
  assertBrokerCode(() => b.ack('sub_nope', ids[0]), 'NOT_FOUND');

  const stats = b.subscriptionStats('A');
  assert.equal(stats.unacked, 0);
  assert.equal(stats.deliverableNow, 0);
  b.close();
});

// ------------------------------------------------------------- 保留期与缺口

test('保留期自生效起算；过期未确认先报缺口且只报一次，再投递存活通知', () => {
  const h = openBroker('retention-gap');
  const b = h.broker;
  const c = h.clock;

  c.set(0);
  b.ensureSubscription({ id: 'g' });
  const g1 = b.publish({ title: '短保留', retentionMs: 100 });

  // 保留期内可投递
  assert.equal(b.claim('g', { limit: 10 }).messages.map((m) => m.id)[0], g1.id);
  c.set(99);
  assert.equal(b.claim('g', { limit: 10 }).messages.map((m) => m.id)[0], g1.id);

  // 恰在过期点 now = effective + retention → 过期：成为缺口，不再投递
  c.set(100);
  const atExpiry = b.claim('g', { limit: 10 });
  assert.equal(atExpiry.messages.length, 0);
  assert.deepEqual(atExpiry.gaps.map((x) => x.id), [g1.id]);
  assert.equal(atExpiry.gaps[0].expiredAt, 100);

  // 缺口只报告一次（已持久化登记）
  const again = b.claim('g', { limit: 10 });
  assert.deepEqual(again.gaps, []);
  assert.equal(b.listGaps('g').length, 1);

  // 混合场景：两条过期（按序）+ 一条仍在保留期 → gaps 在前且有序，messages 为存活者
  const h2 = openBroker('gap-mix');
  h2.clock.set(0);
  h2.broker.ensureSubscription({ id: 'gm' });
  const x1 = h2.broker.publish({ title: 'x1', retentionMs: 100 });
  const x2 = h2.broker.publish({ title: 'x2', retentionMs: 200 });
  const live = h2.broker.publish({ title: 'live', retentionMs: 100_000 });
  h2.clock.set(300);
  const mixed = h2.broker.claim('gm', { limit: 50 });
  assert.deepEqual(mixed.gaps.map((g) => g.id), [x1.id, x2.id]);
  assert.deepEqual(mixed.messages.map((m) => m.id), [live.id]);
  h2.broker.ack('gm', live.id);
  const afterAck = h2.broker.claim('gm', { limit: 50 });
  assert.deepEqual(afterAck.messages, []);
  assert.deepEqual(afterAck.gaps, []);
  h2.broker.close();
  b.close();
});

// ------------------------------------------------------------- 重启持久化

test('重启后发布/改期/取消/确认/订阅边界与序号全部有效，可续领未确认通知', () => {
  const dbPath = path.join(dir, 'restart.db');

  const c1 = new FakeClock(0);
  const b1 = new Broker({ dbPath, clock: c1, retentionMs: RETENTION_FOREVER });
  const sub = b1.ensureSubscription({ id: 'console-persist', name: '持久控制台' });
  assert.equal(sub.created, true);

  const acked = b1.publish({ title: '已确认' }); // seq2
  assert.equal(b1.claim('console-persist', { limit: 10 }).messages[0].id, acked.id);
  assert.equal(b1.ack('console-persist', acked.id).duplicated, false);

  const dueDuringDowntime = b1.publish({ title: '停机期间到点', effectiveAt: 5000 }); // seq3
  const cancelled = b1.publish({ title: '被取消', effectiveAt: 6000 }); // seq4
  b1.cancel(cancelled.id);
  const rescheduled = b1.publish({ title: '被改期', effectiveAt: 7000 }); // seq5
  b1.reschedule(rescheduled.id, { effectiveAt: 8000 });
  b1.close();

  // 模拟停机：时钟推进到 20000 后用同一文件重新打开代理。
  const c2 = new FakeClock(20_000);
  const b2 = new Broker({ dbPath, clock: c2, retentionMs: RETENTION_FOREVER });
  try {
    const resumed = b2.ensureSubscription({ id: 'console-persist' });
    assert.equal(resumed.created, false);
    assert.equal(resumed.subscription.boundaryAt, sub.subscription.boundaryAt);
    assert.equal(resumed.subscription.boundarySeq, sub.subscription.boundarySeq);

    const flow = b2.claim('console-persist', { limit: 50 }).messages.map((m) => m.id);
    assert.ok(!flow.includes(acked.id), '已确认通知重启后不应再投递');
    assert.ok(flow.includes(dueDuringDowntime.id), '停机期间到点的预约重启后应可领取');
    assert.ok(!flow.includes(cancelled.id), '取消结果必须持久');
    assert.ok(flow.includes(rescheduled.id), '改期后的通知应投递');
    assert.ok(flow.indexOf(dueDuringDowntime.id) < flow.indexOf(rescheduled.id));

    const rs = b2.getMessage(rescheduled.id);
    assert.equal(rs?.effectiveAt, 8000);
    assert.equal(rs?.rescheduleCount, 1);
    assert.equal(b2.getMessage(cancelled.id)?.status, 'cancelled');

    // 全局受理序号计数器持久且连续
    const fresh = b2.publish({ title: '重启后发布' });
    assert.equal(fresh.seq, 6);
    const newSub = b2.ensureSubscription({ id: 'console-after' });
    assert.equal(newSub.subscription.boundarySeq, 7);

    // 重启后的确认同样持久
    b2.ack('console-persist', dueDuringDowntime.id);
    const again = b2.claim('console-persist', { limit: 50 }).messages.map((m) => m.id);
    assert.ok(!again.includes(dueDuringDowntime.id));

    // 缺口登记也持久：另一库场景见下一个测试
  } finally {
    b2.close();
  }
});

test('缺口上报状态在重启后保留，不重复报告', () => {
  const dbPath = path.join(dir, 'gap-restart.db');
  const c1 = new FakeClock(0);
  const b1 = new Broker({ dbPath, clock: c1, retentionMs: RETENTION_FOREVER });
  b1.ensureSubscription({ id: 'g' });
  const g = b1.publish({ title: 'expired', retentionMs: 100 });
  assert.equal(b1.claim('g').messages.map((m) => m.id)[0], g.id);
  c1.advance(10_000);
  const gaps = b1.claim('g');
  assert.deepEqual(gaps.gaps.map((x) => x.id), [g.id]);
  b1.close();

  const b2 = new Broker({ dbPath, clock: new FakeClock(20_000), retentionMs: RETENTION_FOREVER });
  try {
    assert.equal(b2.listGaps('g').length, 1);
    const claim = b2.claim('g', { limit: 10 });
    assert.deepEqual(claim.gaps, []);
    assert.deepEqual(claim.messages, []);
  } finally {
    b2.close();
  }
});

// --------------------------------------------- 性能：停机积压不拖慢前台操作

test('大量预约停机到点后，重启发布与订阅开通开销不随积压逐条增长', () => {
  const dbPath = path.join(dir, 'perf-backlog.db');
  const n = Number(process.env.EB_PERF_N ?? 3000);

  const c1 = new FakeClock(0);
  const b1 = new Broker({ dbPath, clock: c1, retentionMs: RETENTION_FOREVER });
  b1.ensureSubscription({ id: 'old-console' }); // 边界 (0,1)

  const setupStart = performance.now();
  for (let i = 0; i < n; i++) {
    b1.publish({
      title: `backlog-${i}`,
      category: 'screen-refresh',
      effectiveAt: 5000 + (i % 4000),
      retentionMs: RETENTION_FOREVER,
      payload: { i },
    });
  }
  const setupMs = performance.now() - setupStart;
  b1.close();

  // 停机期间所有预约到点（时钟 20000 > 最大生效 8999）。
  const b2Start = performance.now();
  const b2 = new Broker({ dbPath, clock: new FakeClock(20_000), retentionMs: RETENTION_FOREVER });
  const startupMs = performance.now() - b2Start;

  // 旧订阅续领第一批：索引有序查询 + LIMIT，返回最早 5 条，而非扫描/加载全部积压。
  const claimStart = performance.now();
  const first = b2.claim('old-console', { limit: 5 });
  const claimMs = performance.now() - claimStart;
  assert.equal(first.messages.length, 5);
  assert.equal(first.messages[0].effectiveAt, 5000);
  assert.equal(first.messages[0].seq, 2);
  assert.deepEqual(
    first.messages.map((m) => m.seq),
    [2, 3, 4, 5, 6],
  );

  // 受保护操作 1：新发布（立即），逐次计时。
  const pubTimes: number[] = [];
  for (let i = 0; i < 20; i++) {
    const t = performance.now();
    b2.publish({ title: `live-publish-${i}`, category: 'screen-refresh' });
    pubTimes.push(performance.now() - t);
  }

  // 受保护操作 2：新订阅开通，逐次计时。
  const subTimes: number[] = [];
  for (let i = 0; i < 20; i++) {
    const t = performance.now();
    b2.ensureSubscription({ id: `perf-new-sub-${i}`, name: '性能测试控制台' });
    subTimes.push(performance.now() - t);
  }

  const pubMax = Math.max(...pubTimes);
  const subMax = Math.max(...subTimes);
  console.log(
    `[perf-backlog] N=${n} 造数=${setupMs.toFixed(0)}ms 重启打开=${startupMs.toFixed(1)}ms ` +
      `claim5=${claimMs.toFixed(2)}ms 发布 max/avg=${pubMax.toFixed(2)}/${avg(pubTimes).toFixed(2)}ms ` +
      `开通 max/avg=${subMax.toFixed(2)}/${avg(subTimes).toFixed(2)}ms`,
  );

  // 宽松上界（容器 / 共享 CI 也不应偶发超过）；关键是 SQL 路径与 N 无关。
  assert.ok(startupMs < 3000, `重启打开数据库过慢: ${startupMs}ms`);
  assert.ok(pubMax < 500, `发布前台开销随积压增长? max=${pubMax}ms`);
  assert.ok(subMax < 500, `开通订阅前台开销随积压增长? max=${subMax}ms`);
  assert.ok(claimMs < 500, `领取首批过慢: ${claimMs}ms`);

  // 重启后新开通的订阅边界在 20000：全部积压（<=8999）都是历史，领取为空且走索引。
  const brandNew = b2.ensureSubscription({ id: 'brand-new-at-restart' });
  assert.equal(brandNew.created, true);
  const freshClaim = b2.claim('brand-new-at-restart', { limit: 10 });
  assert.deepEqual(freshClaim.messages, []);
  assert.deepEqual(freshClaim.gaps, []);

  b2.close();
});

test('大规模过期未确认在一次续领中集合式登记缺口，随后正常投递存活通知', () => {
  const dbPath = path.join(dir, 'gap-scale.db');
  const n = Number(process.env.EB_GAP_N ?? 800);
  const clock = new FakeClock(0);
  const b = new Broker({ dbPath, clock, retentionMs: RETENTION_FOREVER });
  b.ensureSubscription({ id: 'gs' });
  for (let i = 0; i < n; i++) {
    b.publish({ title: `gap-${i}`, retentionMs: 100, payload: { i } });
  }
  clock.set(100_000);

  const start = performance.now();
  const result = b.claim('gs', { limit: 10 });
  const ms = performance.now() - start;
  assert.equal(result.gaps.length, n);
  assert.equal(result.messages.length, 0);
  console.log(`[gap-scale] N=${n} 缺口登记+领取耗时=${ms.toFixed(1)}ms`);
  assert.ok(ms < 3000, `缺口处理过慢: ${ms}ms`);

  // 再领一次：缺口不重复报告，也没有可投递消息。
  const second = b.claim('gs', { limit: 10 });
  assert.deepEqual(second.gaps, []);
  assert.deepEqual(second.messages, []);
  assert.equal(b.listGaps('gs').length, n);
  b.close();
});
