/**
 * 代理时钟。
 *
 * 代理时钟是唯一权威时间源：
 *  - 立即通知的生效时刻 = 受理时刻；
 *  - 预约通知的目标时刻必须严格晚于受理时刻；
 *  - 改期 / 取消的锁定判断、到点判断、保留期判断全部使用该时钟。
 *
 * 生产环境使用 SystemClock（Date.now，毫秒）；
 * 测试使用 FakeClock 手动推进，以便确定性地模拟“停机期间大量预约到点”。
 */
export interface BrokerClock {
  now(): number;
}

export class SystemClock implements BrokerClock {
  now(): number {
    return Date.now();
  }
}

export class FakeClock implements BrokerClock {
  private current: number;

  constructor(start: number = 0) {
    this.current = Number.isFinite(start) ? start : 0;
  }

  now(): number {
    return this.current;
  }

  /** 向前推进毫秒数（模拟停机 / 时间流逝），返回当前时钟值。 */
  advance(ms: number): number {
    this.current += ms;
    return this.current;
  }

  /** 直接设定时钟值。 */
  set(value: number): number {
    this.current = value;
    return this.current;
  }
}
