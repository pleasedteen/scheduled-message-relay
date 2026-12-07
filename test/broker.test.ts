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

// ====================== 等间隔预约（设备校准有限场次系列） ======================

test('等间隔预约：首场必须未来；创建只占一个受理序号且不预展开任何场次', () => {
  const h = openBroker('series-create');
  const b = h.broker;
  const c = h.clock;
  c.set(1000);

  assertBrokerCode(
    () => b.createSchedule({ title: '无时间', intervalMs: 100, count: 3 }),
    'VALIDATION',
  );
  assertBrokerCode(
    () => b.createSchedule({ title: 'x', effectiveAt: 1000, intervalMs: 100, count: 3 }),
    'PAST_TIME',
  );
  assertBrokerCode(
    () => b.createSchedule({ title: 'x', delayMs: 100, intervalMs: 0, count: 3 }),
    'VALIDATION',
  );
  assertBrokerCode(
    () => b.createSchedule({ title: 'x', delayMs: 100, intervalMs: 100, count: 0 }),
    'VALIDATION',
  );
  assertBrokerCode(
    () => b.createSchedule({ title: 'x', delayMs: 100, intervalMs: 100, count: 1.5 }),
    'VALIDATION',
  );
  assertBrokerCode(
    () => b.createSchedule({ title: 'x', delayMs: 100, intervalMs: 100, count: 3, effectiveAt: 2000 }),
    'VALIDATION',
  );

  const sch = b.createSchedule({
    title: '投影周期校准',
    category: 'device-calibration',
    delayMs: 1000,
    intervalMs: 500,
    count: 4,
    payload: { deviceId: 'PJ-1' },
  });
  assert.equal(sch.seq, 1); // 失败的创建全部回滚，未消耗序号
  assert.equal(sch.firstEffectiveAt, 2000);
  assert.equal(sch.totalCount, 4);
  assert.equal(sch.remainingCount, 4);
  assert.equal(sch.materializedCount, 0);
  assert.equal(sch.nextDueAt, 2000);
  assert.equal(sch.status, 'active');

  // 到点前 messages 表里没有任何场次行（不预展开）。
  const rawCount = Number(
    (b.store.db.prepare(`SELECT COUNT(*) AS n FROM messages`).get() as { n: number | bigint }).n,
  );
  assert.equal(rawCount, 0);

  // 后续单条发布继续使用全局受理计数器（序号不与场次冲突）。
  c.set(1100);
  const one = b.publish({ title: '单条', effectiveAt: 3000 });
  assert.equal(one.seq, 2);
  b.close();
});

test('等间隔预约：按生效时间逐场投递，独立确认与保留期，过期照常报缺口', () => {
  const h = openBroker('series-delivery');
  const b = h.broker;
  const c = h.clock;
  c.set(0);
  b.ensureSubscription({ id: 'c' });

  // 三场：1000 / 2000 / 3000，每场保留期 150ms。
  const sch = b.createSchedule({
    title: '校准',
    category: 'device-calibration',
    delayMs: 1000,
    intervalMs: 1000,
    count: 3,
    retentionMs: 150,
  });

  c.set(999);
  assert.deepEqual(b.claim('c', { limit: 10 }).messages, []);

  c.set(1000);
  const first = b.claim('c', { limit: 10 });
  assert.deepEqual(first.messages.map((m) => m.occurrenceIndex), [0]);
  assert.equal(first.messages[0].effectiveAt, 1000);
  assert.equal(first.messages[0].seriesId, sch.id);
  assert.equal(first.messages[0].retentionMs, 150);
  assert.equal(first.messages[0].seq, sch.seq); // 场次沿用预约受理序号
  // 第一场不确认，稍后过期成缺口；先确认一个不存在的场次 id 报 404 由既有测试覆盖。

  c.set(2000);
  const second = b.claim('c', { limit: 10 });
  // 第一场已过保留期（1150 < 2000）：进入 gaps 且不再作为消息投递；第二场正常投递。
  assert.deepEqual(second.gaps.map((g) => g.id), [`${sch.id}#occ-0`]);
  assert.deepEqual(second.messages.map((m) => m.occurrenceIndex), [1]);
  b.ack('c', second.messages[0].id); // 确认第二场

  // 缺口只报一次。
  const gapOnly = b.claim('c', { limit: 10 });
  assert.deepEqual(gapOnly.gaps, []);
  assert.deepEqual(gapOnly.messages, []);

  c.set(3000);
  const third = b.claim('c', { limit: 10 });
  assert.deepEqual(third.gaps, []);
  assert.deepEqual(third.messages.map((m) => m.occurrenceIndex), [2]);
  b.ack('c', third.messages[0].id);

  c.set(4000);
  const empty = b.claim('c', { limit: 10 });
  assert.deepEqual(empty.messages, []);
  assert.deepEqual(empty.gaps, []);
  assert.equal(b.listGaps('c').length, 1);
  const done = b.getSchedule(sch.id)!;
  assert.equal(done.status, 'completed');
  assert.equal(done.materializedCount, 3);
  assert.equal(done.remainingCount, 0);
  assert.equal(done.nextDueAt, null);
  // 全部场次到点后取消同样锁定（重复取消幂等只针对已 cancelled 的预约）。
  assertBrokerCode(() => b.cancelSchedule(sch.id), 'SCHEDULE_LOCKED');
  assertBrokerCode(() => b.adjustSchedule(sch.id, { intervalMs: 1 }), 'SCHEDULE_LOCKED');
  b.close();
});

test('等间隔预约：与单条通知按生效时间合并，同刻按原发布受理顺序，调整后也一样', () => {
  const h = openBroker('series-merge');
  const b = h.broker;
  const c = h.clock;
  c.set(0);
  b.ensureSubscription({ id: 'c' }); // 开通占用 seq=1

  // 预约 seq=2，首场 1000、间隔 1000、共 3 场 → 1000/2000/3000。
  const sch = b.createSchedule({ title: 'S', delayMs: 1000, intervalMs: 1000, count: 3 });
  assert.equal(sch.seq, 2);

  // 单条 seq=3 也在 1000 到点：同刻序号更大，应排在预约首场之后。
  const at1000 = b.publish({ title: 'M1000', effectiveAt: 1000 });
  assert.equal(at1000.seq, 3);
  // 单条 seq=4 在 2000 到点：同刻排在预约第二场（seq=2）之后。
  const at2000 = b.publish({ title: 'M2000', effectiveAt: 2000 });
  assert.equal(at2000.seq, 4);

  c.set(3000);
  const flow = b.claim('c', { limit: 50 }).messages;
  assert.deepEqual(
    flow.map((m) => [m.effectiveAt, m.seq, m.occurrenceIndex]),
    [
      [1000, 2, 0],
      [1000, 3, null],
      [2000, 2, 1],
      [2000, 4, null],
      [3000, 2, 2],
    ],
  );

  // 调整后（全部未到点的新预约）：同刻顺序仍只看原发布受理序号。
  const h2 = openBroker('series-merge-adjust');
  h2.clock.set(0);
  h2.broker.ensureSubscription({ id: 'c' });
  const sch2 = h2.broker.createSchedule({ title: 'S2', delayMs: 5000, intervalMs: 1000, count: 2 });
  h2.clock.set(100);
  const later = h2.broker.publish({ title: 'later-single', effectiveAt: 9000 });
  h2.clock.set(200);
  // 把预约调整到首场 9000、间隔 2000（seq 不变）。
  h2.broker.adjustSchedule(sch2.id, { effectiveAt: 9000, intervalMs: 2000 });
  h2.clock.set(9000);
  const merged = h2.broker.claim('c', { limit: 10 }).messages;
  assert.deepEqual(
    merged.map((m) => [m.effectiveAt, m.seq]),
    [
      [9000, sch2.seq], // 预约首场（受理更早）
      [9000, later.seq],
    ],
  );
  for (const m of merged) h2.broker.ack('c', m.id);
  h2.clock.set(11_000);
  assert.deepEqual(
    h2.broker.claim('c', { limit: 10 }).messages.map((m) => [m.effectiveAt, m.occurrenceIndex]),
    [[11_000, 1]],
  );
  h2.broker.close();
  b.close();
});

test('等间隔预约：未到点可改首场和间隔（剩余次数照旧）或全部取消；到点即锁定', () => {
  const h = openBroker('series-adjust');
  const b = h.broker;
  const c = h.clock;
  c.set(0);

  const sch = b.createSchedule({ title: '校准', delayMs: 1000, intervalMs: 500, count: 4 });
  assert.deepEqual([sch.firstEffectiveAt, sch.intervalMs, sch.totalCount], [1000, 500, 4]);

  // 只改间隔
  c.set(100);
  const v1 = b.adjustSchedule(sch.id, { intervalMs: 700 });
  assert.equal(v1.intervalMs, 700);
  assert.equal(v1.firstEffectiveAt, 1000);
  assert.equal(v1.totalCount, 4); // 剩余次数照旧
  assert.equal(v1.adjustCount, 1);

  // 只改首场（延迟形式）
  const v2 = b.adjustSchedule(sch.id, { delayMs: 2000 });
  assert.equal(v2.firstEffectiveAt, 2100);
  assert.equal(v2.intervalMs, 700);
  assert.equal(v2.remainingCount, 4);
  assert.equal(v2.nextDueAt, 2100);

  // 空调整 / 目标过去 / 非法间隔
  assertBrokerCode(() => b.adjustSchedule(sch.id, {}), 'VALIDATION');
  assertBrokerCode(() => b.adjustSchedule(sch.id, { effectiveAt: 50 }), 'PAST_TIME');
  assertBrokerCode(() => b.adjustSchedule(sch.id, { intervalMs: -1 }), 'VALIDATION');

  // 调整后场次按新参数排布：2100 / 2800 / 3500 / 4200
  b.ensureSubscription({ id: 'c' });
  c.set(2800);
  assert.deepEqual(
    b.claim('c', { limit: 10 }).messages.map((m) => [m.effectiveAt, m.occurrenceIndex]),
    [
      [2100, 0],
      [2800, 1],
    ],
  );

  // 首场已到点 → 调整与取消都锁定（即使一场都没被领取）。
  assertBrokerCode(() => b.adjustSchedule(sch.id, { intervalMs: 1 }), 'SCHEDULE_LOCKED');
  assertBrokerCode(() => b.cancelSchedule(sch.id), 'SCHEDULE_LOCKED');

  // 场次不能走单条通知的改期 / 取消接口，必须通过所属预约管理。
  const occRows = b.store.db
    .prepare(`SELECT id FROM messages WHERE series_id = ? ORDER BY occurrence_index LIMIT 1`)
    .all(sch.id) as Array<{ id: string }>;
  assert.equal(occRows.length, 1);
  assertBrokerCode(() => b.reschedule(occRows[0].id, { delayMs: 100 }), 'VALIDATION');
  assertBrokerCode(() => b.cancel(occRows[0].id), 'VALIDATION');

  // 另一个全程未到点的预约可以全部取消，取消后不再产生任何场次。
  const doomed = b.createSchedule({ title: '将取消', delayMs: 9000, intervalMs: 1000, count: 3 });
  c.set(3000);
  const cancelled = b.cancelSchedule(doomed.id);
  assert.equal(cancelled.status, 'cancelled');
  assert.equal(b.cancelSchedule(doomed.id).status, 'cancelled'); // 幂等
  assertBrokerCode(() => b.adjustSchedule(doomed.id, { intervalMs: 1 }), 'CANCELLED');
  c.set(20_000);
  const later = b.claim('c', { limit: 50 });
  assert.ok(!later.messages.some((m) => m.seriesId === doomed.id));
  assert.equal(b.getSchedule(doomed.id)!.remainingCount, 0);
  b.close();
});

test('等间隔预约：订阅开通边界对场次同样生效，各订阅独立确认互不影响', () => {
  const h = openBroker('series-boundary');
  const b = h.broker;
  const c = h.clock;

  c.set(0);
  // 预约受理 seq=1，场次在 1000/2000/3000。
  const sch = b.createSchedule({ title: 'S', delayMs: 1000, intervalMs: 1000, count: 3 });

  // 订阅 A 在首场之前开通：三场都可见。
  c.set(500);
  b.ensureSubscription({ id: 'A' });

  // 订阅 B 在 t=2000 开通：首场（1000）归历史，只能看到第二、三场。
  c.set(2000);
  b.ensureSubscription({ id: 'B' });

  c.set(3000);
  const aFlow = b.claim('A', { limit: 10 }).messages;
  assert.deepEqual(aFlow.map((m) => m.occurrenceIndex), [0, 1, 2]);
  const bFlow = b.claim('B', { limit: 10 }).messages;
  // B 在 t=2000 开通：第一场 (2000? 不，首场为 1000) 早已是历史；
  // 第二场生效时刻恰好 2000 但预约受理序号早于开通序号，同刻也归历史，故只收到第三场。
  assert.deepEqual(bFlow.map((m) => m.occurrenceIndex), [2]);

  // A 确认全部，B 不受影响。
  for (const m of aFlow) b.ack('A', m.id);
  assert.deepEqual(b.claim('A', { limit: 10 }).messages, []);
  assert.deepEqual(
    b.claim('B', { limit: 10 }).messages.map((m) => m.occurrenceIndex),
    [2],
  );

  // 精确同刻划界：t=5999 受理预约（首场 6000，受理序号较早）；t=6000 开通订阅 D，
  // 边界时刻与首场相同但受理序号更大 → 首场按受理顺序归历史，D 只收到第二场。
  c.set(5999);
  const edge2 = b.createSchedule({ title: 'edge2', delayMs: 1, intervalMs: 1000, count: 2 });
  c.set(6000);
  b.ensureSubscription({ id: 'D' });
  c.set(7000);
  const dFlow = b.claim('D', { limit: 10 }).messages;
  assert.deepEqual(dFlow.map((m) => [m.seriesId, m.occurrenceIndex]), [
    [edge2.id, 1], // 首场 (6000, edge2.seq) 同刻但受理更早 → 归历史
  ]);
  b.close();
});

test('等间隔预约：同库重启后调整与确认仍有效，停机跨过生效点也能续领', () => {
  const dbPath = path.join(dir, 'series-restart.db');

  const c1 = new FakeClock(0);
  const b1 = new Broker({ dbPath, clock: c1, retentionMs: RETENTION_FOREVER });
  b1.ensureSubscription({ id: 'console' });
  // 场次原计划 1000/2000/3000/4000。
  const sch = b1.createSchedule({ title: '重启校准', delayMs: 1000, intervalMs: 1000, count: 4 });
  c1.set(500);
  // 首场未到点时调整：首场 2500、间隔 500 → 2500/3000/3500/4000，剩余 4 场。
  b1.adjustSchedule(sch.id, { effectiveAt: 2500, intervalMs: 500 });

  // 停机前只物化并确认第一场。
  c1.set(2500);
  const before = b1.claim('console', { limit: 10 });
  assert.deepEqual(before.messages.map((m) => m.occurrenceIndex), [0]);
  b1.ack('console', before.messages[0].id);
  b1.close();

  // 停机跨过剩余三个生效点（3000/3500/4000），重启时已是 t=10000。
  const b2 = new Broker({ dbPath, clock: new FakeClock(10_000), retentionMs: RETENTION_FOREVER });
  try {
    const view = b2.getSchedule(sch.id)!;
    assert.equal(view.firstEffectiveAt, 2500);
    assert.equal(view.intervalMs, 500);
    assert.equal(view.adjustCount, 1);
    // 重启无扫描：completed 标记在首次领取物化时才落盘；剩余场次按时钟即时计算为 0。
    assert.equal(view.remainingCount, 0);
    assert.equal(view.materializedCount, 4);
    assert.equal(view.nextDueAt, null);

    const resumed = b2.claim('console', { limit: 50 });
    assert.equal(b2.getSchedule(sch.id)!.status, 'completed'); // 领取后收尾
    // 第一场已确认不再投递；停机期间到点的三场续领齐全且按序。
    assert.deepEqual(resumed.messages.map((m) => m.occurrenceIndex), [1, 2, 3]);
    assert.deepEqual(
      resumed.messages.map((m) => m.effectiveAt),
      [3000, 3500, 4000],
    );
    assert.ok(resumed.messages.every((m) => m.seriesId === sch.id));

    // 重启后的确认同样持久。
    for (const m of resumed.messages) b2.ack('console', m.id);
    assert.deepEqual(b2.claim('console', { limit: 50 }).messages, []);

    // 重启后新预约的受理序号在旧计数器之后继续递增。
    const fresh = b2.createSchedule({ title: '重启后预约', delayMs: 100, intervalMs: 100, count: 2 });
    assert.ok(fresh.seq > sch.seq);
  } finally {
    b2.close();
  }
});

test('等间隔预约：创建/调整/取消与重启的前台开销不随场次增长，首批限量不展开全部未过期场次', () => {
  const dbPath = path.join(dir, 'series-perf.db');
  const n = Number(process.env.EB_SERIES_N ?? 2000);

  const c1 = new FakeClock(0);
  const b1 = new Broker({ dbPath, clock: c1, retentionMs: RETENTION_FOREVER });
  b1.ensureSubscription({ id: 'old' });
  // 单条预约携带 n 个场次，但创建只写一行 schedules。
  const t0 = performance.now();
  const big = b1.createSchedule({ title: 'big', delayMs: 1000, intervalMs: 10, count: n });
  const createMs = performance.now() - t0;
  assert.equal(
    Number((b1.store.db.prepare(`SELECT COUNT(*) AS n FROM messages`).get() as { n: number | bigint }).n),
    0,
    '创建时不得预物化任何场次',
  );

  const t1 = performance.now();
  b1.adjustSchedule(big.id, { effectiveAt: 5000, intervalMs: 20 });
  const adjustMs = performance.now() - t1;
  const t2 = performance.now();
  b1.cancelSchedule(
    b1.createSchedule({ title: 'other', delayMs: 9000, intervalMs: 100, count: n }).id,
  );
  const cancelMs = performance.now() - t2;
  b1.close();

  // 重启打开库：无启动扫描、无场次展开。
  const openStart = performance.now();
  const b2 = new Broker({ dbPath, clock: new FakeClock(100_000), retentionMs: RETENTION_FOREVER });
  const openMs = performance.now() - openStart;

  // 首批限量领取：只返回 limit 条；物化行数受“到点场次”约束而非全部未过期场次。
  const claimStart = performance.now();
  const first = b2.claim('old', { limit: 5 });
  const claimMs = performance.now() - claimStart;
  assert.equal(first.messages.length, 5);
  assert.deepEqual(first.messages.map((m) => m.occurrenceIndex), [0, 1, 2, 3, 4]);

  console.log(
    `[series-perf] N=${n} 创建=${createMs.toFixed(2)}ms 调整=${adjustMs.toFixed(2)}ms ` +
      `取消=${cancelMs.toFixed(2)}ms 重启打开=${openMs.toFixed(2)}ms 首批claim5=${claimMs.toFixed(2)}ms`,
  );
  assert.ok(createMs < 500, `创建开销随场次增长? ${createMs}ms`);
  assert.ok(adjustMs < 500, `调整开销随场次增长? ${adjustMs}ms`);
  assert.ok(cancelMs < 500, `取消开销随场次增长? ${cancelMs}ms`);
  assert.ok(openMs < 3000, `重启打开过慢? ${openMs}ms`);
  assert.ok(claimMs < 1000, `首批领取过慢? ${claimMs}ms`);
  b2.close();
});
