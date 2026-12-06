/**
 * 领域模型与对外接口类型。
 *
 * 排序与划界的核心约定（见 README「语义说明」）：
 *  - 每条通知持有不可变的 `seq`：它是“原发布受理顺序”的全局受理序号，
 *    即使改期也不变，作为同一生效时刻的并列排序键。
 *  - 每个订阅持有开通时的边界 `(boundaryAt, boundarySeq)`。
 *  - 一条通知对该订阅可见，当且仅当排序键
 *        (effectiveAt, seq) > (boundaryAt, boundarySeq)
 *    （字典序）。该规则同时处理“同一时刻开通订阅与受理立即发布，
 *    以代理受理顺序划界”。
 */

export type MessageKind = 'immediate' | 'scheduled';
export type MessageStatus = 'active' | 'cancelled';

/** 通知类别：展馆场景内置两类，也允许任意自定义字符串。 */
export type NotificationCategory =
  | 'screen-refresh'
  | 'device-calibration'
  | (string & {});

/** 持久化的通知记录（camelCase，对应 messages 表一行）。 */
export interface MessageRecord {
  id: string;
  /** 原发布受理顺序（全局受理序号），改期不变。 */
  seq: number;
  kind: MessageKind;
  category: string;
  title: string;
  body: string;
  /** 任意 JSON 可序列化负载。 */
  payload: unknown;
  /** 发布受理时刻（代理时钟，epoch 毫秒）。 */
  acceptedAt: number;
  /** 生效时刻（代理时钟，epoch 毫秒）；立即通知等于 acceptedAt。 */
  effectiveAt: number;
  /** 保留期毫秒数，自 effectiveAt 起算。 */
  retentionMs: number;
  status: MessageStatus;
  cancelledAt: number | null;
  /** 累计改期次数。 */
  rescheduleCount: number;
  updatedAt: number;
}

/** 订阅记录（对应 subscriptions 表一行）。 */
export interface SubscriptionRecord {
  id: string;
  name: string;
  /** 开通受理时刻。 */
  boundaryAt: number;
  /** 开通受理的全局序号（与消息 seq 共用同一受理计数器）。 */
  boundarySeq: number;
  createdAt: number;
}

/** 已过期、无法再投递的未确认通知（缺口）。 */
export interface GapItem {
  id: string;
  seq: number;
  category: string;
  title: string;
  effectiveAt: number;
  /** 过期时刻 = effectiveAt + retentionMs。 */
  expiredAt: number;
}

/** claim 的结果：先给缺口，再给仍在保留期内、可投递的通知。 */
export interface ClaimResult {
  gaps: GapItem[];
  messages: MessageRecord[];
  /** 本次领取时的代理时钟。 */
  claimedAt: number;
}

/** 发布 / 改期请求中的时间表达方式（二选一，或都不给表示立即）。 */
export interface TimeSpec {
  /** 绝对生效时刻（代理时钟 epoch 毫秒）。 */
  effectiveAt?: number;
  /** 相对受理时刻的延迟毫秒数。 */
  delayMs?: number;
}

export interface PublishInput extends TimeSpec {
  title: string;
  body?: string;
  category?: string;
  payload?: unknown;
  /** 单条通知保留期；缺省使用代理默认保留期。 */
  retentionMs?: number;
}

export interface RescheduleInput extends TimeSpec {}

export interface EnsureSubscriptionInput {
  /** 控制台稳定 ID；不传则由代理生成。重复开通同一 ID 返回原订阅（边界不变）。 */
  id?: string;
  name?: string;
}

export interface AckResult {
  ok: true;
  messageId: string;
  ackedAt: number;
  /** true 表示该确认此前已成功记录（幂等）。 */
  duplicated: boolean;
}

export interface SubscriptionStats {
  subscription: SubscriptionRecord;
  /** 可见且未确认的通知总数（含已过期缺口）。 */
  unacked: number;
  /** 其中已过保留期、被报告为缺口的数量。 */
  gaps: number;
  /** 当前时刻仍可投递（到点且在保留期内）的未确认通知数。 */
  deliverableNow: number;
}

/** 对外暴露的缺口历史记录。 */
export interface GapRecord extends GapItem {
  subscriptionId: string;
  reportedAt: number;
}

export type ErrorCode =
  | 'VALIDATION'
  | 'NOT_FOUND'
  | 'PAST_TIME'
  | 'DUE_LOCKED'
  | 'CANCELLED'
  | 'CONFLICT';

/** 业务错误：携带稳定错误码与建议 HTTP 状态码。 */
export class BrokerError extends Error {
  readonly code: ErrorCode;
  readonly httpStatus: number;

  constructor(code: ErrorCode, message: string, httpStatus?: number) {
    super(message);
    this.name = 'BrokerError';
    this.code = code;
    this.httpStatus = httpStatus ?? BrokerError.defaultStatus(code);
  }

  static defaultStatus(code: ErrorCode): number {
    switch (code) {
      case 'NOT_FOUND':
        return 404;
      case 'CONFLICT':
      case 'DUE_LOCKED':
      case 'CANCELLED':
        return 409;
      case 'VALIDATION':
      case 'PAST_TIME':
      default:
        return 400;
    }
  }
}
