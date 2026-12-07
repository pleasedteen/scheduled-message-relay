/**
 * 代理的极简 HTTP 客户端：供控制台接入示例与本地测试复用。
 * 控制台也可以直接用任意 HTTP 客户端（curl / fetch / requests）按 README 调用。
 */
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

export interface ErrorBody {
  error?: { code?: string; message?: string };
}

export class BrokerHttpError extends Error {
  readonly status: number;
  readonly code: string;
  readonly body: ErrorBody;

  constructor(status: number, body: unknown, url: string) {
    const b = (body ?? {}) as ErrorBody;
    super(`Broker HTTP ${status} ${url}: ${b.error?.message ?? JSON.stringify(body)}`);
    this.name = 'BrokerHttpError';
    this.status = status;
    this.code = b.error?.code ?? 'HTTP_ERROR';
    this.body = b;
  }
}

export interface ClockResponse {
  now: number;
  iso?: string;
}

export interface ListEnvelope<T> {
  items: T[];
  count: number;
}

export class BrokerClient {
  private readonly base: string;
  private readonly fetchImpl: typeof fetch;

  constructor(baseUrl: string, fetchImpl: typeof fetch = globalThis.fetch) {
    this.base = baseUrl.replace(/\/+$/, '');
    this.fetchImpl = fetchImpl;
  }

  private async request<T>(method: string, path: string, body?: unknown): Promise<T> {
    const url = `${this.base}${path}`;
    const headers: Record<string, string> = { accept: 'application/json' };
    let payload: string | undefined;
    if (body !== undefined) {
      headers['content-type'] = 'application/json';
      payload = JSON.stringify(body);
    }
    const response = await this.fetchImpl(url, { method, headers, body: payload });
    const text = await response.text();
    const data = text.length > 0 ? (JSON.parse(text) as unknown) : null;
    if (!response.ok) {
      throw new BrokerHttpError(response.status, data, path);
    }
    return data as T;
  }

  health(): Promise<{ ok: boolean; status: string; now: number }> {
    return this.request('GET', '/health');
  }

  clock(): Promise<ClockResponse> {
    return this.request('GET', '/clock');
  }

  publish(input: PublishInput): Promise<MessageRecord> {
    return this.request('POST', '/messages', input);
  }

  getMessage(id: string): Promise<MessageRecord> {
    return this.request('GET', `/messages/${encodeURIComponent(id)}`);
  }

  listMessages(params: { category?: string; status?: string; limit?: number } = {}): Promise<ListEnvelope<MessageRecord>> {
    const q = new URLSearchParams();
    if (params.category) q.set('category', params.category);
    if (params.status) q.set('status', params.status);
    if (params.limit !== undefined) q.set('limit', String(params.limit));
    const suffix = q.toString() ? `?${q.toString()}` : '';
    return this.request('GET', `/messages${suffix}`);
  }

  reschedule(id: string, spec: RescheduleInput): Promise<MessageRecord> {
    return this.request('POST', `/messages/${encodeURIComponent(id)}/reschedule`, spec);
  }

  cancel(id: string): Promise<MessageRecord> {
    return this.request('POST', `/messages/${encodeURIComponent(id)}/cancel`);
  }

  createSchedule(input: CreateScheduleInput): Promise<ScheduleRecord> {
    return this.request('POST', '/schedules', input);
  }

  listSchedules(params: { status?: string; limit?: number } = {}): Promise<ListEnvelope<ScheduleRecord>> {
    const q = new URLSearchParams();
    if (params.status) q.set('status', params.status);
    if (params.limit !== undefined) q.set('limit', String(params.limit));
    const suffix = q.toString() ? `?${q.toString()}` : '';
    return this.request('GET', `/schedules${suffix}`);
  }

  getSchedule(id: string): Promise<ScheduleRecord> {
    return this.request('GET', `/schedules/${encodeURIComponent(id)}`);
  }

  adjustSchedule(id: string, spec: AdjustScheduleInput): Promise<ScheduleRecord> {
    return this.request('POST', `/schedules/${encodeURIComponent(id)}/adjust`, spec);
  }

  cancelSchedule(id: string): Promise<ScheduleRecord> {
    return this.request('POST', `/schedules/${encodeURIComponent(id)}/cancel`);
  }

  ensureSubscription(input: EnsureSubscriptionInput = {}): Promise<{ subscription: SubscriptionRecord; created: boolean }> {
    return this.request('POST', '/subscriptions', input);
  }

  putSubscription(id: string, name?: string): Promise<{ subscription: SubscriptionRecord; created: boolean }> {
    return this.request('PUT', `/subscriptions/${encodeURIComponent(id)}`, { name });
  }

  listSubscriptions(): Promise<ListEnvelope<SubscriptionRecord>> {
    return this.request('GET', '/subscriptions');
  }

  subscriptionStats(id: string): Promise<SubscriptionStats> {
    return this.request('GET', `/subscriptions/${encodeURIComponent(id)}`);
  }

  claim(id: string, limit?: number): Promise<ClaimResult> {
    return this.request('POST', `/subscriptions/${encodeURIComponent(id)}/claim`, { limit });
  }

  ack(id: string, messageId: string): Promise<AckResult> {
    return this.request('POST', `/subscriptions/${encodeURIComponent(id)}/ack`, { messageId });
  }

  gaps(id: string): Promise<ListEnvelope<GapRecord>> {
    return this.request('GET', `/subscriptions/${encodeURIComponent(id)}/gaps`);
  }
}
