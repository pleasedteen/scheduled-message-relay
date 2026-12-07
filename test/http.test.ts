/**
 * 端到端 HTTP 测试：启动真实 `node src/cli.ts` 子进程，
 * 通过 src/client.ts（与控制台相同的 HTTP/JSON 协议）验证：
 *  - 健康/时钟/路由索引
 *  - 发布 → 领取 → 逐条确认 → 空队列的完整链路
 *  - HTTP 错误码映射（400/404/409 + 稳定 code）
 *  - 真实时钟下的到点锁定与改期
 *  - 短保留期缺口经 HTTP 上报
 *  - 8 个控制台并发订阅、各收齐 40 条且顺序与受理顺序一致
 *  - 真实进程停机重启后数据/边界/未确认续领/预约到点投递
 */
import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import path from 'node:path';
import { BrokerClient, BrokerHttpError } from '../src/client.ts';
import type { BrokerOverview } from '../src/broker.ts';
import { makeTempDir, rmrf, sleep, startCliServer, type StartedServer } from './helpers.ts';

const dir = makeTempDir('eb-http-');
let server: StartedServer;
let client: BrokerClient;

before(async () => {
  server = await startCliServer({ dbPath: path.join(dir, 'http-main.db'), retentionMs: 60_000 });
  client = new BrokerClient(server.baseUrl);
  await client.health();
});

after(async () => {
  if (server) await server.stop();
  rmrf(dir);
});

function expectHttpError(err: unknown, status: number, code: string): void {
  assert.ok(err instanceof BrokerHttpError, `期望 BrokerHttpError，实际 ${String(err)}`);
  assert.equal((err as BrokerHttpError).status, status);
  assert.equal((err as BrokerHttpError).code, code);
}

test('基础端点：根索引、health、clock、overview', async () => {
  const health = await client.health();
  assert.equal(health.ok, true);
  assert.equal(typeof health.now, 'number');
  assert.ok(Math.abs(health.now - Date.now()) < 10_000);

  const clock = await client.clock();
  assert.ok(Math.abs(clock.now - Date.now()) < 10_000);

  const overview = await client.listSubscriptions();
  assert.ok(Array.isArray(overview.items));

  const root = (await fetch(`${server.baseUrl}/`).then((r) => r.json())) as {
    service: string;
    endpoints: string[];
  };
  assert.equal(root.service, 'exhibit-message-broker');
  assert.ok(Array.isArray(root.endpoints) && root.endpoints.length > 10);

  const notFound = await fetch(`${server.baseUrl}/no/such/route`);
  assert.equal(notFound.status, 404);
  const body = (await notFound.json()) as { error: { code: string } };
  assert.equal(body.error.code, 'NOT_FOUND');
});

test('完整链路：发布屏幕刷新 → 按序领取 → 逐条确认 → 队列清空', async () => {
  await client.ensureSubscription({ id: 'http-console-1', name: 'HTTP 一号馆控制台' });

  const published = await client.publish({
    category: 'screen-refresh',
    title: 'HTTP 链路测试刷新',
    body: '端到端',
    payload: { hall: 'A', screenId: 'A-TEST' },
  });
  assert.equal(published.kind, 'immediate');
  assert.equal(published.category, 'screen-refresh');
  assert.deepEqual(published.payload, { hall: 'A', screenId: 'A-TEST' });

  const claim = await client.claim('http-console-1', 10);
  assert.equal(claim.gaps.length, 0);
  const mine = claim.messages.filter((m) => m.id === published.id);
  assert.equal(mine.length, 1);

  const ack = await client.ack('http-console-1', published.id);
  assert.equal(ack.ok, true);
  assert.equal(ack.duplicated, false);
  const ackAgain = await client.ack('http-console-1', published.id);
  assert.equal(ackAgain.duplicated, true);

  const after = await client.claim('http-console-1', 10);
  assert.ok(!after.messages.some((m) => m.id === published.id));

  const stats = await client.subscriptionStats('http-console-1');
  assert.equal(stats.subscription.id, 'http-console-1');
  assert.equal(stats.unacked, 0);
  assert.equal(stats.deliverableNow, 0);
});

test('HTTP 错误映射：过去时间 400/PAST_TIME，资源缺失 404/NOT_FOUND', async () => {
  await assert.rejects(
    client.publish({ title: 'past', effectiveAt: Date.now() - 1000 }),
    (err: unknown) => {
      expectHttpError(err, 400, 'PAST_TIME');
      return true;
    },
  );

  await assert.rejects(client.getMessage('msg_nope'), (err: unknown) => {
    expectHttpError(err, 404, 'NOT_FOUND');
    return true;
  });
  await assert.rejects(client.reschedule('msg_nope', { delayMs: 100 }), (err: unknown) => {
    expectHttpError(err, 404, 'NOT_FOUND');
    return true;
  });
  await assert.rejects(client.cancel('msg_nope'), (err: unknown) => {
    expectHttpError(err, 404, 'NOT_FOUND');
    return true;
  });
  await assert.rejects(client.claim('sub_nope'), (err: unknown) => {
    expectHttpError(err, 404, 'NOT_FOUND');
    return true;
  });
  await assert.rejects(client.ack('http-console-1', 'msg_nope'), (err: unknown) => {
    expectHttpError(err, 404, 'NOT_FOUND');
    return true;
  });

  // 非法 JSON / 非对象请求体
  const badJson = await fetch(`${server.baseUrl}/messages`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: '{not-json',
  });
  assert.equal(badJson.status, 400);
  const badBody = await fetch(`${server.baseUrl}/subscriptions/http-console-1/ack`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({}),
  });
  assert.equal(badBody.status, 400);
});

test('真实时钟：到点前可取消/改期，到点后 409/DUE_LOCKED', { timeout: 15_000 }, async () => {
  await client.ensureSubscription({ id: 'lock-watcher' });

  const quickCancel = await client.publish({ title: '立即取消', delayMs: 5000 });
  const cancelled = await client.cancel(quickCancel.id);
  assert.equal(cancelled.status, 'cancelled');

  const dueLocked = await client.publish({ title: '到点锁定', delayMs: 250 });
  await sleep(420); // 越过 250ms 生效点（含调度余量）
  await assert.rejects(client.cancel(dueLocked.id), (err: unknown) => {
    expectHttpError(err, 409, 'DUE_LOCKED');
    return true;
  });
  await assert.rejects(client.reschedule(dueLocked.id, { delayMs: 10_000 }), (err: unknown) => {
    expectHttpError(err, 409, 'DUE_LOCKED');
    return true;
  });

  // 到点前改到更近的未来时刻，改期生效
  const moved = await client.publish({ title: '改期到 80ms 后', delayMs: 5000 });
  const before = Date.now();
  const updated = await client.reschedule(moved.id, { delayMs: 80 });
  assert.ok(updated.effectiveAt >= before + 70);
  await sleep(220);
  const claim = await client.claim('lock-watcher', 50);
  assert.ok(claim.messages.some((m) => m.id === moved.id), '改期后的通知应在新时刻投递');
});

test('HTTP 保留期缺口：过期未确认先报告，随后不再重复报告', { timeout: 10_000 }, async () => {
  await client.ensureSubscription({ id: 'gap-http' });
  const g = await client.publish({
    title: 'HTTP 短保留缺口',
    category: 'device-calibration',
    retentionMs: 700,
  });

  const immediate = await client.claim('gap-http', 10);
  assert.ok(immediate.messages.some((m) => m.id === g.id));
  // 故意不确认，模拟控制台断线 / 未处理。

  await sleep(950); // 越过 700ms 保留期

  const resume = await client.claim('gap-http', 10);
  assert.equal(resume.messages.length, 0);
  assert.deepEqual(resume.gaps.map((x) => x.id), [g.id]);
  assert.equal(resume.gaps[0].expiredAt - resume.gaps[0].effectiveAt, 700);

  const second = await client.claim('gap-http', 10);
  assert.deepEqual(second.gaps, []);

  const history = await client.gaps('gap-http');
  assert.equal(history.count, 1);
  assert.equal(history.items[0].id, g.id);
});

test('并发：8 个控制台独立订阅，各收齐 40 条且顺序等于受理顺序', { timeout: 30_000 }, async () => {
  const consoles = Array.from({ length: 8 }, (_, i) => `fan-console-${String(i).padStart(2, '0')}`);
  for (const id of consoles) {
    await client.ensureSubscription({ id, name: `并发控制台 ${id}` });
  }

  const expectedIds: string[] = [];
  const total = 40;
  for (let i = 0; i < total; i++) {
    const m = await client.publish({
      category: i % 2 === 0 ? 'screen-refresh' : 'device-calibration',
      title: `并发通知 ${i}`,
      payload: { index: i },
    });
    expectedIds.push(m.id);
  }
  assert.equal(new Set(expectedIds).size, total);

  async function drain(subId: string): Promise<string[]> {
    const collected: string[] = [];
    const deadline = Date.now() + 20_000;
    while (collected.length < total && Date.now() < deadline) {
      const result = await client.claim(subId, 100);
      for (const m of result.messages) {
        collected.push(m.id);
        await client.ack(subId, m.id); // 逐条确认
      }
      if (result.messages.length === 0) await sleep(20);
    }
    return collected;
  }

  const results = await Promise.all(consoles.map((id) => drain(id)));
  for (let i = 0; i < consoles.length; i++) {
    assert.equal(results[i].length, total, `${consoles[i]} 应收齐 ${total} 条`);
    assert.deepEqual(results[i], expectedIds, `${consoles[i]} 领取顺序应与受理顺序一致`);
    const empty = await client.claim(consoles[i], 100);
    assert.equal(empty.messages.length, 0);
  }

  const subs = await client.listSubscriptions();
  assert.ok(subs.items.length >= 8);
});

test('真实进程重启：边界/数据/确认持久，续领未确认通知并收到停机期间预约', { timeout: 40_000 }, async () => {
  const dbPath = path.join(dir, 'http-restart.db');
  const srv1 = await startCliServer({ dbPath, retentionMs: 60_000 });
  const c1 = new BrokerClient(srv1.baseUrl);

  const sub = await c1.ensureSubscription({ id: 'restart-console', name: '重启演练控制台' });
  const acked = await c1.publish({ title: '重启前已确认' });
  const firstClaim = await c1.claim('restart-console', 10);
  assert.ok(firstClaim.messages.some((m) => m.id === acked.id));
  await c1.ack('restart-console', acked.id);

  const unacked = await c1.publish({ title: '重启前领取但未确认' });
  await c1.claim('restart-console', 10); // 领取后不 ack，模拟断线

  const scheduled = await c1.publish({ title: '停机期间到点的预约', delayMs: 3000 });

  await srv1.stop();
  await sleep(200);

  const srv2 = await startCliServer({ dbPath, retentionMs: 60_000 });
  const c2 = new BrokerClient(srv2.baseUrl);
  try {
    const resumed = await c2.ensureSubscription({ id: 'restart-console' });
    assert.equal(resumed.created, false);
    assert.equal(resumed.subscription.boundaryAt, sub.subscription.boundaryAt);
    assert.equal(resumed.subscription.boundarySeq, sub.subscription.boundarySeq);

    // 未确认的立即通知立刻可续领；已确认的不再出现
    const resume = await c2.claim('restart-console', 50);
    const ids = resume.messages.map((m) => m.id);
    assert.ok(ids.includes(unacked.id), '未确认通知应在重启后续领');
    assert.ok(!ids.includes(acked.id), '已确认通知不应重复投递');
    await c2.ack('restart-console', unacked.id);

    // 预约在停机窗口内到点；重启后轮询领取必须收到
    let foundScheduled = false;
    for (let i = 0; i < 40; i++) {
      const r = await c2.claim('restart-console', 50);
      if (r.messages.some((m) => m.id === scheduled.id)) {
        foundScheduled = true;
        await c2.ack('restart-console', scheduled.id);
        break;
      }
      await sleep(200);
    }
    assert.ok(foundScheduled, '重启后应能领取停机期间到点的预约通知');

    // 重启后新发布与新订阅开通正常
    const afterRestart = await c2.publish({ title: '重启后新发布' });
    assert.ok(afterRestart.seq > sub.subscription.boundarySeq);
    const fresh = await c2.ensureSubscription({ id: 'restart-new-console' });
    assert.equal(fresh.created, true);

    // 数据概览可读
    const overview = (await fetch(`${srv2.baseUrl}/overview`).then((r) =>
      r.json(),
    )) as BrokerOverview;
    assert.ok(overview.messages >= 4);
    assert.ok(overview.subscriptions >= 2);
  } finally {
    await srv2.stop();
  }
});

test('等间隔预约 HTTP：创建/调整/取消/锁定错误码，场次按序领取并逐条确认', { timeout: 15_000 }, async () => {
  await client.ensureSubscription({ id: 'series-console' });

  // 参数校验：首场必须给且在未来，间隔 / 次数合法。
  await assert.rejects(
    client.createSchedule({ title: 'bad', intervalMs: 100, count: 3 } as never),
    (err: unknown) => {
      expectHttpError(err, 400, 'VALIDATION');
      return true;
    },
  );
  await assert.rejects(
    client.createSchedule({ title: 'bad', delayMs: 100, intervalMs: 0, count: 3 }),
    (err: unknown) => {
      expectHttpError(err, 400, 'VALIDATION');
      return true;
    },
  );
  await assert.rejects(
    client.createSchedule({ title: 'bad', delayMs: 100, intervalMs: 100, count: 0 }),
    (err: unknown) => {
      expectHttpError(err, 400, 'VALIDATION');
      return true;
    },
  );
  await assert.rejects(
    client.createSchedule({ title: 'past', effectiveAt: Date.now() - 1000, intervalMs: 100, count: 3 }),
    (err: unknown) => {
      expectHttpError(err, 400, 'PAST_TIME');
      return true;
    },
  );

  // 三场，间隔 300ms；调整为间隔 250ms 后首场仍在 ~400ms 后，三场 ~900ms 内全部到点。
  const sch = await client.createSchedule({
    title: 'HTTP 周期校准',
    category: 'device-calibration',
    delayMs: 400,
    intervalMs: 300,
    count: 3,
    payload: { deviceId: 'PJ-HTTP' },
  });
  assert.equal(sch.status, 'active');
  assert.equal(sch.totalCount, 3);
  assert.equal(sch.remainingCount, 3);
  assert.equal(sch.materializedCount, 0);
  assert.ok(sch.nextDueAt !== null && sch.nextDueAt > Date.now());

  // 详情与列表可读。
  const fetched = await client.getSchedule(sch.id);
  assert.equal(fetched.id, sch.id);
  const listed = await client.listSchedules({ status: 'active' });
  assert.ok(listed.items.some((s) => s.id === sch.id));

  // 未到点调整间隔（首场不变，剩余次数照旧）。
  const adjusted = await client.adjustSchedule(sch.id, { intervalMs: 250 });
  assert.equal(adjusted.intervalMs, 250);
  assert.equal(adjusted.totalCount, 3);
  assert.equal(adjusted.adjustCount, 1);
  const firstDueAt = adjusted.nextDueAt!;

  // 不存在的预约 → 404。
  await assert.rejects(client.getSchedule('sch_nope'), (err: unknown) => {
    expectHttpError(err, 404, 'NOT_FOUND');
    return true;
  });

  // 显式等待首场跨过生效点，先验证到点即锁定（与是否领取无关）。
  while (Date.now() < firstDueAt + 50) await sleep(20);
  await assert.rejects(client.adjustSchedule(sch.id, { intervalMs: 1 }), (err: unknown) => {
    expectHttpError(err, 409, 'SCHEDULE_LOCKED');
    return true;
  });
  await assert.rejects(client.cancelSchedule(sch.id), (err: unknown) => {
    expectHttpError(err, 409, 'SCHEDULE_LOCKED');
    return true;
  });
  // 等待三场全部到点，按序领取并逐条确认（停机/轮询语义一致）。
  const occurrenceIds: string[] = [];
  const deadline = Date.now() + 8000;
  while (occurrenceIds.length < 3 && Date.now() < deadline) {
    const r = await client.claim('series-console', 20);
    for (const m of r.messages) {
      if (m.seriesId === sch.id && !occurrenceIds.includes(m.id)) {
        occurrenceIds.push(m.id);
        await client.ack('series-console', m.id);
      }
    }
    if (occurrenceIds.length < 3) await sleep(100);
  }
  assert.equal(occurrenceIds.length, 3, '应收齐三个场次');

  // 场次 id 为确定性的 scheduleId#occ-k。
  assert.deepEqual(occurrenceIds, [
    `${sch.id}#occ-0`,
    `${sch.id}#occ-1`,
    `${sch.id}#occ-2`,
  ]);

  // 全部场次到点（completed）后取消仍被锁定，不会被当成幂等取消。
  const finished = await client.getSchedule(sch.id);
  assert.equal(finished.status, 'completed');
  await assert.rejects(client.cancelSchedule(sch.id), (err: unknown) => {
    expectHttpError(err, 409, 'SCHEDULE_LOCKED');
    return true;
  });

  // 全程未到点的预约可全部取消，取消后不会产生场次。
  const doomed = await client.createSchedule({
    title: 'HTTP 将取消',
    delayMs: 60_000,
    intervalMs: 1000,
    count: 5,
  });
  const cancelled = await client.cancelSchedule(doomed.id);
  assert.equal(cancelled.status, 'cancelled');
  const idem = await client.cancelSchedule(doomed.id);
  assert.equal(idem.status, 'cancelled');
  await assert.rejects(client.adjustSchedule(doomed.id, { intervalMs: 1 }), (err: unknown) => {
    expectHttpError(err, 409, 'CANCELLED');
    return true;
  });
});

test('等间隔预约 HTTP：真实进程重启跨越多个生效点，调整与确认持久且可续领', { timeout: 40_000 }, async () => {
  const dbPath = path.join(dir, 'http-series-restart.db');
  const srv1 = await startCliServer({ dbPath, retentionMs: 60_000 });
  const c1 = new BrokerClient(srv1.baseUrl);

  await c1.ensureSubscription({ id: 'series-restart-console' });
  // 原计划首场 600ms 后、间隔 400ms、共 4 场。
  const sch = await c1.createSchedule({
    title: '重启演练校准',
    category: 'device-calibration',
    delayMs: 600,
    intervalMs: 400,
    count: 4,
  });
  // 首场未到点调整：首场 800ms、间隔 500ms → 800/1300/1800/2300。
  const adjusted = await c1.adjustSchedule(sch.id, { delayMs: 800, intervalMs: 500 });
  assert.equal(adjusted.firstEffectiveAt > Date.now(), true);

  await srv1.stop();
  await sleep(200);

  // 停机时间足够长，重启时四个场次全部已到点。
  await sleep(3000);
  const srv2 = await startCliServer({ dbPath, retentionMs: 60_000 });
  const c2 = new BrokerClient(srv2.baseUrl);
  try {
    const view = await c2.getSchedule(sch.id);
    assert.equal(view.intervalMs, 500);
    assert.equal(view.adjustCount, 1);
    assert.equal(view.totalCount, 4);

    const resume = await c2.claim('series-restart-console', 50);
    const occ = resume.messages.filter((m) => m.seriesId === sch.id);
    assert.deepEqual(occ.map((m) => m.occurrenceIndex), [0, 1, 2, 3]);
    const effs = occ.map((m) => m.effectiveAt);
    assert.deepEqual(effs, [effs[0], effs[0] + 500, effs[0] + 1000, effs[0] + 1500]);

    // 重启后逐条确认持久，再领不重复。
    for (const m of occ) await c2.ack('series-restart-console', m.id);
    const again = await c2.claim('series-restart-console', 50);
    assert.ok(!again.messages.some((m) => m.seriesId === sch.id));

    const after = await c2.getSchedule(sch.id);
    assert.equal(after.status, 'completed');
    assert.equal(after.remainingCount, 0);

    const overview = (await fetch(`${srv2.baseUrl}/overview`).then((r) => r.json())) as BrokerOverview;
    assert.ok(overview.schedules >= 1);
    assert.ok(overview.activeSchedules >= 0);
  } finally {
    await srv2.stop();
  }
});
