#!/usr/bin/env node
/**
 * 示例控制台：独立订阅、按序领取、逐条确认；续领时先报告缺口再投递。
 *
 *   npm run demo:console -- --sub console-screen-01
 *   node examples/console-demo.ts --url http://127.0.0.1:8787 --duration-ms 20000
 *
 * 这是一个“控制程序”的最小参考实现：断线后重跑同一 --sub 即可续领未确认通知。
 */
import { BrokerClient, BrokerHttpError } from '../src/client.ts';

interface Args {
  url: string;
  sub: string;
  intervalMs: number;
  durationMs: number;
  limit: number;
}

function parseArgs(argv: string[]): Args {
  const args: Args = {
    url: process.env.BROKER_URL ?? 'http://127.0.0.1:8787',
    sub: process.env.DEMO_SUB ?? 'console-screen-01',
    intervalMs: 500,
    durationMs: 15_000,
    limit: 10,
  };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === '--url') args.url = argv[++i] ?? args.url;
    else if (a === '--sub') args.sub = argv[++i] ?? args.sub;
    else if (a === '--interval-ms') args.intervalMs = Number(argv[++i]) || args.intervalMs;
    else if (a === '--duration-ms') args.durationMs = Number(argv[++i]) || args.durationMs;
    else if (a === '--limit') args.limit = Number(argv[++i]) || args.limit;
  }
  return args;
}

const ts = (): string => new Date().toISOString().slice(11, 23);

async function main(): Promise<void> {
  const args = parseArgs(process.argv.slice(2));
  const client = new BrokerClient(args.url);

  // 开通（或断线重连后续订）稳定订阅；边界由代理按受理顺序划界。
  const ensured = await client.ensureSubscription({ id: args.sub, name: `示例控制台 ${args.sub}` });
  console.log(`[${ts()}] 控制台 ${args.sub} 就绪 (created=${ensured.created})，边界 seq=${ensured.subscription.boundarySeq}`);

  let delivered = 0;
  let acked = 0;
  let gapCount = 0;
  const deadline = Date.now() + args.durationMs;
  let stopping = false;
  process.on('SIGINT', () => {
    stopping = true;
  });

  while (!stopping && Date.now() < deadline) {
    try {
      const result = await client.claim(args.sub, args.limit);

      // 1) 先报告缺口（已过期未确认）。
      for (const gap of result.gaps) {
        gapCount += 1;
        console.warn(
          `[${ts()}] ⚠ 缺口报告: seq=${gap.seq} ${gap.category}《${gap.title}》` +
            ` 生效=${new Date(gap.effectiveAt).toISOString()} 已于 ${new Date(gap.expiredAt).toISOString()} 过期，无法投递`,
        );
      }

      // 2) 再按序领取通知，逐条确认。
      for (const message of result.messages) {
        delivered += 1;
        console.log(
          `[${ts()}] ↓ 领取 seq=${String(message.seq).padStart(4)} ${message.category.padEnd(20)}` +
            `《${message.title}》 id=${message.id}`,
        );
        console.log(`           payload=${JSON.stringify(message.payload)}`);
        const ack = await client.ack(args.sub, message.id);
        if (!ack.duplicated) acked += 1;
        console.log(`[${ts()}] ✓ 已确认 ${message.id} (ackedAt=${ack.ackedAt}${ack.duplicated ? ', 重复确认幂等' : ''})`);
      }
    } catch (err) {
      if (err instanceof BrokerHttpError && err.status === 404) {
        console.error(`[${ts()}] 订阅/资源不存在：${err.message}；将在 2s 后重试…`);
      } else {
        console.error(`[${ts()}] 领取失败：${err instanceof Error ? err.message : String(err)}；将在 1s 后重试…`);
      }
      await new Promise((r) => setTimeout(r, 1000));
    }

    if (!stopping && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, args.intervalMs));
    }
  }

  const stats = await client.subscriptionStats(args.sub).catch(() => null);
  console.log('------------------------------------------------------------');
  console.log(
    `[${ts()}] 演示结束：领取 ${delivered} 条，确认 ${acked} 条，缺口 ${gapCount} 条。` +
      (stats ? ` 当前未确认=${stats.unacked}，可投递=${stats.deliverableNow}，缺口记录=${stats.gaps}。` : ''),
  );
  console.log('提示：用相同 --sub 重新运行本脚本即可续领未确认通知。');
}

main().catch((err) => {
  console.error('console-demo 致命错误:', err);
  process.exit(1);
});
