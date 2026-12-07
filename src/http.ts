/**
 * HTTP/JSON 接口层（Node 内置 http，无第三方框架）。
 *
 * 路由一览（详见 README「接口说明」）：
 *   GET  /                         服务信息与路由索引
 *   GET  /health                   健康检查
 *   GET  /clock                    代理当前时钟
 *   GET  /overview                 持久化数据概览
 *
 *   POST /messages                 发布（立即 / 预约）
 *   GET  /messages                 列表（?category=&status=&limit=）
 *   GET  /messages/:id             详情
 *   POST /messages/:id/reschedule   改期 { effectiveAt | delayMs }
 *   POST /messages/:id/cancel      取消
 *
 *   POST /subscriptions            开通订阅 { id?, name? }（同 ID 幂等续订）
 *   PUT  /subscriptions/:id        按指定 ID 开通 / 续订
 *   GET  /subscriptions            订阅列表
 *   GET  /subscriptions/:id        订阅状态与计数
 *   POST /subscriptions/:id/claim  领取 { limit? } → { gaps, messages, claimedAt }
 *   POST /subscriptions/:id/ack    逐条确认 { messageId }
 *   GET  /subscriptions/:id/gaps   缺口历史
 *
 * 所有 Broker 方法都是同步执行的；这里仅在读取请求体时 await，
 * 因此不存在“事务跨 await”导致的穿插。
 */
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import { Broker } from './broker.ts';
import { BrokerError } from './types.ts';
import type {
  AckResult,
  AdjustScheduleInput,
  ClaimResult,
  CreateScheduleInput,
  EnsureSubscriptionInput,
  GapRecord,
  MessageRecord,
  PublishInput,
  RescheduleInput,
  ScheduleRecord,
  SubscriptionRecord,
  SubscriptionStats,
} from './types.ts';

export interface HttpServerOptions {
  accessLog?: boolean;
}

const MAX_BODY_BYTES = 1024 * 1024;

const CORS_HEADERS: Record<string, string> = {
  'access-control-allow-origin': '*',
  'access-control-allow-methods': 'GET, POST, PUT, OPTIONS',
  'access-control-allow-headers': 'content-type',
  'access-control-max-age': '86400',
};

function sendJson(res: http.ServerResponse, status: number, body: unknown): void {
  const data = JSON.stringify(body);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(data),
    ...CORS_HEADERS,
  });
  res.end(data);
}

function sendError(res: http.ServerResponse, status: number, code: string, message: string): void {
  sendJson(res, status, { error: { code, message } });
}

/** 读取并解析 JSON 请求体；空体视为 {}。 */
function readJsonBody(req: http.IncomingMessage): Promise<Record<string, unknown>> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let size = 0;
    let settled = false;
    req.on('data', (chunk: Buffer | string) => {
      const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
      size += buf.length;
      if (size > MAX_BODY_BYTES) {
        if (!settled) {
          settled = true;
          reject(new BrokerError('VALIDATION', '请求体超过 1MB 限制'));
        }
        req.destroy();
        return;
      }
      chunks.push(buf);
    });
    req.on('end', () => {
      if (settled) return;
      const raw = Buffer.concat(chunks).toString('utf8').trim();
      if (raw === '') {
        resolve({});
        return;
      }
      try {
        const parsed = JSON.parse(raw) as unknown;
        if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
          reject(new BrokerError('VALIDATION', '请求体必须是 JSON 对象'));
          return;
        }
        resolve(parsed as Record<string, unknown>);
      } catch {
        reject(new BrokerError('VALIDATION', '请求体不是合法 JSON'));
      }
    });
    req.on('error', (err) => {
      if (!settled) {
        settled = true;
        reject(err);
      }
    });
  });
}

function decodeSegment(segment: string): string {
  try {
    return decodeURIComponent(segment);
  } catch {
    return segment;
  }
}

interface RouteContext {
  broker: Broker;
  req: http.IncomingMessage;
  res: http.ServerResponse;
  method: string;
  parts: string[];
  query: URLSearchParams;
}

async function handleRoute(ctx: RouteContext): Promise<void> {
  const { broker, req, res, method, parts, query } = ctx;
  const p0 = parts[0];

  // ------------------------------------------------------------ 基础端点
  if (parts.length === 0 && method === 'GET') {
    sendJson(res, 200, {
      service: 'exhibit-message-broker',
      version: '1.0.0',
      time: broker.now(),
      docs: '见 README.md「接口说明」',
      endpoints: [
        'GET  /health',
        'GET  /clock',
        'GET  /overview',
        'POST /messages',
        'GET  /messages',
        'GET  /messages/:id',
        'POST /messages/:id/reschedule',
        'POST /messages/:id/cancel',
        'POST /schedules',
        'GET  /schedules',
        'GET  /schedules/:id',
        'POST /schedules/:id/adjust',
        'POST /schedules/:id/cancel',
        'POST /subscriptions',
        'PUT  /subscriptions/:id',
        'GET  /subscriptions',
        'GET  /subscriptions/:id',
        'POST /subscriptions/:id/claim',
        'POST /subscriptions/:id/ack',
        'GET  /subscriptions/:id/gaps',
      ],
    });
    return;
  }

  if (p0 === 'health' && parts.length === 1 && method === 'GET') {
    sendJson(res, 200, { ok: true, status: 'ok', now: broker.now(), iso: new Date(broker.now()).toISOString() });
    return;
  }

  if (p0 === 'clock' && parts.length === 1 && method === 'GET') {
    sendJson(res, 200, { now: broker.now(), iso: new Date(broker.now()).toISOString() });
    return;
  }

  if (p0 === 'overview' && parts.length === 1 && method === 'GET') {
    sendJson(res, 200, broker.overview());
    return;
  }

  // -------------------------------------------------------------- 通知
  if (p0 === 'messages') {
    if (parts.length === 1 && method === 'POST') {
      const body = await readJsonBody(req);
      const message = broker.publish(body as unknown as PublishInput);
      sendJson(res, 201, message satisfies MessageRecord);
      return;
    }

    if (parts.length === 1 && method === 'GET') {
      const limitRaw = query.get('limit');
      const items = broker.listMessages({
        category: query.get('category') ?? undefined,
        status: query.get('status') ?? undefined,
        limit: limitRaw !== null ? Number(limitRaw) : undefined,
      });
      sendJson(res, 200, { items, count: items.length });
      return;
    }

    const messageId = parts[1];
    if (parts.length === 2 && method === 'GET') {
      const message = broker.getMessage(messageId);
      if (!message) {
        sendError(res, 404, 'NOT_FOUND', `通知不存在: ${messageId}`);
        return;
      }
      sendJson(res, 200, message);
      return;
    }

    if (parts.length === 3 && parts[2] === 'reschedule' && method === 'POST') {
      const body = await readJsonBody(req);
      const updated = broker.reschedule(messageId, body as unknown as RescheduleInput);
      sendJson(res, 200, updated);
      return;
    }

    if (parts.length === 3 && parts[2] === 'cancel' && method === 'POST') {
      const updated = broker.cancel(messageId);
      sendJson(res, 200, updated);
      return;
    }
  }

  // ------------------------------------------------------ 等间隔预约（系列）
  if (p0 === 'schedules') {
    if (parts.length === 1 && method === 'POST') {
      const body = await readJsonBody(req);
      const schedule = broker.createSchedule(body as unknown as CreateScheduleInput);
      sendJson(res, 201, schedule satisfies ScheduleRecord);
      return;
    }

    if (parts.length === 1 && method === 'GET') {
      const limitRaw = query.get('limit');
      const items = broker.listSchedules({
        status: query.get('status') ?? undefined,
        limit: limitRaw !== null ? Number(limitRaw) : undefined,
      });
      sendJson(res, 200, { items, count: items.length });
      return;
    }

    const scheduleId = parts[1];
    if (parts.length === 2 && method === 'GET') {
      const schedule = broker.getSchedule(scheduleId);
      if (!schedule) {
        sendError(res, 404, 'NOT_FOUND', `等间隔预约不存在: ${scheduleId}`);
        return;
      }
      sendJson(res, 200, schedule);
      return;
    }

    if (parts.length === 3 && parts[2] === 'adjust' && method === 'POST') {
      const body = await readJsonBody(req);
      const updated = broker.adjustSchedule(scheduleId, body as unknown as AdjustScheduleInput);
      sendJson(res, 200, updated);
      return;
    }

    if (parts.length === 3 && parts[2] === 'cancel' && method === 'POST') {
      const updated = broker.cancelSchedule(scheduleId);
      sendJson(res, 200, updated);
      return;
    }
  }

  // -------------------------------------------------------------- 订阅
  if (p0 === 'subscriptions') {
    if (parts.length === 1 && method === 'POST') {
      const body = await readJsonBody(req);
      const result = broker.ensureSubscription(body as unknown as EnsureSubscriptionInput);
      sendJson(res, result.created ? 201 : 200, result satisfies { subscription: SubscriptionRecord; created: boolean });
      return;
    }

    if (parts.length === 1 && method === 'GET') {
      const items = broker.listSubscriptions();
      sendJson(res, 200, { items, count: items.length });
      return;
    }

    const subId = parts[1];

    if (parts.length === 2 && method === 'PUT') {
      const body = await readJsonBody(req);
      const result = broker.ensureSubscription({ id: subId, name: typeof body.name === 'string' ? body.name : undefined });
      sendJson(res, result.created ? 201 : 200, result);
      return;
    }

    if (parts.length === 2 && method === 'GET') {
      const stats: SubscriptionStats = broker.subscriptionStats(subId);
      sendJson(res, 200, stats);
      return;
    }

    if (parts.length === 3 && parts[2] === 'claim' && method === 'POST') {
      const body = await readJsonBody(req);
      const result: ClaimResult = broker.claim(subId, { limit: body.limit !== undefined ? Number(body.limit) : undefined });
      sendJson(res, 200, result);
      return;
    }

    if (parts.length === 3 && parts[2] === 'ack' && method === 'POST') {
      const body = await readJsonBody(req);
      const messageId = body.messageId;
      if (typeof messageId !== 'string' || messageId === '') {
        throw new BrokerError('VALIDATION', 'ack 请求体必须包含非空字符串 messageId');
      }
      const result: AckResult = broker.ack(subId, messageId);
      sendJson(res, 200, result);
      return;
    }

    if (parts.length === 3 && parts[2] === 'gaps' && method === 'GET') {
      const items: GapRecord[] = broker.listGaps(subId);
      sendJson(res, 200, { items, count: items.length });
      return;
    }
  }

  sendError(res, 404, 'NOT_FOUND', `未找到路由: ${method} ${ctx.query ? '' : ''}${req.url ?? ''}`);
}

export function createHttpServer(broker: Broker, options: HttpServerOptions = {}): http.Server {
  const server = http.createServer((req, res) => {
    const startedAt = Date.now();
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    const rawParts = url.pathname.split('/').filter((segment) => segment !== '');
    const parts = rawParts.map(decodeSegment);

    res.setHeader('access-control-allow-origin', '*');
    res.setHeader('access-control-allow-methods', 'GET, POST, PUT, OPTIONS');
    res.setHeader('access-control-allow-headers', 'content-type');

    if (req.method === 'OPTIONS') {
      res.writeHead(204);
      res.end();
      return;
    }

    handleRoute({ broker, req, res, method: req.method ?? 'GET', parts, query: url.searchParams })
      .catch((err: unknown) => {
        if (err instanceof BrokerError) {
          if (!res.headersSent) sendError(res, err.httpStatus, err.code, err.message);
        } else {
          console.error('[broker] 未处理错误:', err);
          if (!res.headersSent) sendError(res, 500, 'INTERNAL', '代理内部错误');
        }
      })
      .finally(() => {
        if (options.accessLog) {
          const ms = Date.now() - startedAt;
          process.stdout.write(
            `${new Date().toISOString()} ${req.method} ${req.url} -> ${res.statusCode} ${ms}ms\n`,
          );
        }
      });
  });

  return server;
}

/** 在随机空闲端口启动 HTTP 服务，返回实际端口（测试与 CLI 共用）。 */
export function listenOnRandomPort(server: http.Server, host = '127.0.0.1'): Promise<number> {
  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, host, () => {
      const address = server.address() as AddressInfo | null;
      resolve(address?.port ?? 0);
    });
  });
}
