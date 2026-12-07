#!/usr/bin/env node
/**
 * 发布演示：向运行中的代理发布屏幕刷新 / 设备校准通知。
 * 配合 `npm run demo:console` 观察「按生效时刻投递、同刻按受理顺序」。
 *
 *   npm run demo:publish
 *   node examples/publish-demo.ts --url http://127.0.0.1:8787
 */
import { BrokerClient } from '../src/client.ts';

async function main(): Promise<void> {
  const url = process.env.BROKER_URL ?? 'http://127.0.0.1:8787';
  const client = new BrokerClient(url);
  const health = await client.health();
  console.log(`代理健康: ${JSON.stringify(health)}`);
  const clock = await client.clock();
  console.log(`代理时钟: now=${clock.now} (${new Date(clock.now).toISOString()})`);

  const immediate = await client.publish({
    category: 'screen-refresh',
    title: '演示：立即刷新一号馆主屏',
    body: '这是一条受理即生效的立即通知。',
    payload: { hall: 'A', screenId: 'A-ENTRANCE-MAIN', source: 'publish-demo' },
  });
  console.log(`已发布立即通知: seq=${immediate.seq} effectiveAt=${immediate.effectiveAt} id=${immediate.id}`);

  const scheduled1 = await client.publish({
    category: 'device-calibration',
    title: '演示：5 秒后校准二号馆互动屏',
    delayMs: 5000,
    payload: { deviceId: 'B-TOUCH-01', axes: ['touch', 'color'] },
  });
  console.log(`已预约通知(+5s): seq=${scheduled1.seq} effectiveAt=${scheduled1.effectiveAt} id=${scheduled1.id}`);

  const scheduled2 = await client.publish({
    category: 'screen-refresh',
    title: '演示：10 秒后全馆导览屏刷新',
    delayMs: 10_000,
    payload: { scope: 'all-halls', source: 'publish-demo' },
  });
  console.log(`已预约通知(+10s): seq=${scheduled2.seq} effectiveAt=${scheduled2.effectiveAt} id=${scheduled2.id}`);

  // 等间隔预约：一次预约 3 场校准，首场 15s 后、之后每 10s 一场（仅写一行，领取时才展开场次）。
  const series = await client.createSchedule({
    category: 'device-calibration',
    title: '演示：投影等间隔校准（3 场）',
    delayMs: 15_000,
    intervalMs: 10_000,
    count: 3,
    payload: { deviceId: 'PJ-DEMO', axes: ['color-temperature', 'keystone'], source: 'publish-demo' },
  });
  console.log(
    `已创建等间隔预约: seq=${series.seq} 首场=${series.firstEffectiveAt} 间隔=${series.intervalMs}ms ` +
      `场次=${series.totalCount} id=${series.id}`,
  );

  console.log('------------------------------------------------------------');
  console.log('发布完成。请运行 npm run demo:console 查看领取与逐条确认。');
  console.log(`也可尝试取消 / 改期（到点前有效）：`);
  console.log(`  curl -X POST ${url}/messages/${scheduled1.id}/cancel`);
  console.log(`  curl -X POST ${url}/messages/${scheduled2.id}/reschedule -H 'content-type: application/json' -d '{"delayMs":20000}'`);
  console.log(`等间隔预约在首场到点前可调整首场/间隔或全部取消：`);
  console.log(`  curl -X POST ${url}/schedules/${series.id}/adjust -H 'content-type: application/json' -d '{"delayMs":20000,"intervalMs":15000}'`);
  console.log(`  curl -X POST ${url}/schedules/${series.id}/cancel`);
}

main().catch((err) => {
  console.error('publish-demo 失败（请先 npm start）:', err instanceof Error ? err.message : err);
  process.exit(1);
});
