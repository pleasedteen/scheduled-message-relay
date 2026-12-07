# 展馆本地消息代理（Exhibit Message Broker）

用 **TypeScript + Node.js** 实现的本地消息代理，供多个控制程序（控制台）并发访问，
负责投递两类展馆通知：

- `screen-refresh`：展馆屏幕刷新（欢迎页、互动屏内容、导览日程、闭馆待机等）
- `device-calibration`：设备校准（投影色彩/梯形、拼接屏几何对齐、传感器周期校准等）

技术栈刻意保持极简：**零运行时第三方依赖**——HTTP 用 Node 内置 `node:http`，
持久化用 Node 22 内置的 `node:sqlite`（SQLite），TypeScript 源码由 Node 原生类型擦除直接运行，
测试用内置 `node:test`。一条命令 `npm test` 在本机约 **10 秒**跑完 26 个测试（要求预算 80 秒）。

---

## 1. 需求与实现对照

| 需求 | 实现位置 / 保证 |
| --- | --- |
| 以代理时钟为准；立即通知受理即生效；预约只能设在未来 | `src/broker.ts` 的 `resolvePublishEffective`；时钟抽象 `src/clock.ts`（生产 `SystemClock=Date.now`，测试 `FakeClock`）。`effectiveAt <= now` 一律 `400 PAST_TIME` |
| 到点前可取消 / 改到未来时刻；到点后即使无人领取也不能改期或取消 | `Broker.cancel` / `Broker.reschedule`：事务内校验 `now < effectiveAt`，否则 `409 DUE_LOCKED`；改期目标必须 `> now`（`400 PAST_TIME`）。锁定只看时钟，与是否领取/确认无关 |
| 按生效时刻投递；同一时刻按原发布受理顺序 | 排序键 `ORDER BY effective_at ASC, seq ASC`；`seq` 是全局受理计数器分配的**原发布受理序号，改期不变** |
| 各控制台独立订阅，按序领取、逐条确认 | 每订阅独立的 `claim` 有序查询 + `acks(sub_id,msg_id)` 主键；`ack` 幂等；未确认通知始终可再次领取（at-least-once） |
| 新订阅接收开通后才生效的通知，含此前预约但未到点的通知；开通时已到点的归历史；同一时刻开通与立即发布按受理顺序划界 | 订阅边界 `(boundaryAt, boundarySeq)`，可见条件为字典序 `(effectiveAt, seq) > (boundaryAt, boundarySeq)`。该单一规则同时覆盖三种情形（见 §5） |
| 发布、改期、取消、确认成功后重启仍有效 | 全部写操作在单个 `BEGIN IMMEDIATE` 事务内提交到 SQLite（WAL）；`test/http.test.ts` 用真实 CLI 子进程杀进程后同库重启验证 |
| 断线 / 重启后订阅可续领未确认通知 | 控制台使用稳定订阅 ID；`POST /subscriptions`（或 `PUT /subscriptions/:id`）同 ID 重复开通返回**原订阅且边界不变**；领取只排除已 ack 的消息 |
| 保留期自生效时起算，期满停止投递 | 每条通知带 `retention_ms`（发布时可覆盖，默认 24h）；可投递条件 `now < effective_at + retention_ms` |
| 续领时未确认通知已过期：先报告缺口，再继续投递保留期内通知 | `claim` 在同一事务内先集合式选出过期未确认者、写入 `gap_reports` 并作为响应 `gaps` 返回（按序），再返回 `messages`；缺口每订阅每通知只报告一次且持久化；`GET /subscriptions/:id/gaps` 可查历史 |
| 停机期间大量预约到点，重启后仍能快速受理新发布与订阅开通，前台开销不随积压逐条增长 | **没有定时器、没有启动扫描、没有到点状态翻转**；“是否到点/过期”是领取时的索引范围条件。发布=1 条序号更新+1 条插入；开通=1 条序号更新+1 条订阅插入。实测 3000 条到点积压下：重启打开库 0.8ms、发布 max ≈1ms、开通 max ≈0.1ms、首批 5 条领取 ≈2ms（见测试输出 `[perf-backlog]`） |
| 设备校准一次预约有限次等间隔通知；首场必须未来；未到点可改首场/间隔（剩余次数照旧）或全取消，到点即锁；每场独立可见范围/确认/保留期并与单条通知同序合并 | `schedules` 表一行紧凑表示整组场次（`POST /schedules` 等，见 §4.7）；`Broker.createSchedule/adjustSchedule/cancelSchedule`。场次不预展开，仅在 `claim` 内用递归 CTE 懒物化已到点场次（`[series-perf]`：2 万场次下创建/调整/取消 <0.1ms、重启打开 ≈1.4ms、首批 5 条 ≈18ms）；场次沿用预约 `seq`，同刻按原受理顺序合并 |
| SQLite 或本地文件持久化；交付启动与接口说明、自带数据、本地测试；一条命令 80 秒内跑完并输出可读结果 | SQLite 文件 `data/broker.db`；`examples/seed-notifications.json` + `npm run seed` 自带展馆数据；`npm test` 输出 spec 结果与性能行，约 6s |

---

## 2. 环境要求与安装

- **Node.js ≥ 22.5**（开发与验证环境为 v22.23.4，aarch64 Linux）。
  内置 `node:sqlite` 在 22.x 需通过内置模块使用（本项目已在 npm 脚本中抑制其 ExperimentalWarning）；
  直接运行 `.ts` 使用 Node 的 TypeScript 类型擦除，**无需编译步骤**。
- 运行代理与测试**不需要 `npm install` 任何依赖**（全部使用 Node 内置模块）。
- 若希望获得编辑器类型检查，可执行一次 `npm install`（仅安装 `typescript` 与 `@types/node` 作为 devDependencies），然后 `npm run typecheck`。

```bash
node -v          # 期望 v22.5+（实测 v22.23.4）
npm test         # 一条命令：编译？不需要。直接跑 26 个测试并输出可读结果，约 10 秒
```

`npm test` 等价于：

```bash
node --disable-warning=ExperimentalWarning --test --test-reporter=spec \
  test/broker.test.ts test/http.test.ts
```

---

## 3. 启动代理

### 3.1 灌入自带展馆数据（可选但推荐）

```bash
npm run seed            # 灌入 examples/seed-notifications.json 到 data/broker.db
                        # 已灌过会跳过；--force 追加；npm run seed:reset 删库重灌
```

种子包含 7 条展馆通知（2 条屏幕刷新节奏 + 校准等，延迟 2s～60s 依次生效），
并开通示例订阅 `console-screen-01`。仓库内已附带一份生成好的 `data/broker.db`。

### 3.2 启动服务

```bash
npm start
# 或自定义：
node --disable-warning=ExperimentalWarning src/cli.ts \
  --host 127.0.0.1 --port 8787 \
  --db data/broker.db --retention-ms 86400000 --verbose
```

启动成功后输出：

```
============================================================
  展馆本地消息代理已启动
  接口根地址: http://127.0.0.1:8787
  健康检查:   http://127.0.0.1:8787/health
  代理时钟:   http://127.0.0.1:8787/clock
  数据库:     /workspace/data/broker.db
  默认保留期: 86400000 ms
------------------------------------------------------------
BROKER_READY http://127.0.0.1:8787
============================================================
```

配置项（命令行参数优先于环境变量）：

| 参数 | 环境变量 | 默认 | 说明 |
| --- | --- | --- | --- |
| `--host` | `HOST` | `127.0.0.1` | 监听地址；默认仅本机。供局域网控制台访问可设 `0.0.0.0`（本代理无内置鉴权，请自行做好网络隔离） |
| `--port` | `PORT` | `8787` | 端口；传 `0` 由系统分配，实际端口见 `BROKER_READY` 行 |
| `--db` | `BROKER_DB` | `<项目>/data/broker.db` | SQLite 数据库文件路径（目录自动创建） |
| `--retention-ms` | `BROKER_RETENTION_MS` | `86400000`（24h） | 新通知默认保留期；发布时可用 `retentionMs` 逐条覆盖 |
| `--verbose` | `BROKER_ACCESS_LOG=1` | 关 | 打印每请求访问日志 |
| `-h/--help` | — | — | 帮助 |

停止：`Ctrl+C` 或 `SIGTERM`。服务会停止接受新连接、销毁空闲 keep-alive 连接、
关闭数据库，确保事务落盘后退出（5 秒兜底强制退出）。

### 3.3 两个自带示例（另开终端）

```bash
npm run demo:console -- --sub console-screen-01 --duration-ms 20000
npm run demo:publish
```

`demo:console` 是一个最小控制程序参考实现：固定订阅 ID → 循环 `claim` →
**先打印 `⚠ 缺口报告`** → 逐条打印通知并 `ack`；断线后用同一 `--sub` 重跑即可续领。
`demo:publish` 发布 1 条立即通知与 2 条预约通知（+5s / +10s），并打印可直接复制的
取消 / 改期 curl。

---

## 4. HTTP 接口说明

- Base URL：`http://127.0.0.1:8787`
- 请求 / 响应均为 JSON（`Content-Type: application/json`）；时间字段一律为
  **代理时钟的 epoch 毫秒整数**。建议控制台先 `GET /clock` 与代理对齐。
- 所有响应带 `Access-Control-Allow-Origin: *`，并支持 `OPTIONS` 预检。
- 错误响应统一为：

```json
{ "error": { "code": "DUE_LOCKED", "message": "通知已到点（生效时刻 ...，代理当前 ...），到点后不可改期" } }
```

错误码与 HTTP 状态：

| code | HTTP | 含义 |
| --- | --- | --- |
| `VALIDATION` | 400 | 请求参数非法（空标题、时间格式错、limit 非法、JSON 解析失败等） |
| `PAST_TIME` | 400 | 预约 / 改期 / 系列首场目标时刻不严格晚于代理当前时刻 |
| `NOT_FOUND` | 404 | 通知、等间隔预约或订阅不存在 / 路由不存在 |
| `DUE_LOCKED` | 409 | 单条通知已到点，不可取消 / 改期 |
| `CANCELLED` | 409 | 通知 / 等间隔预约已取消，不可改期 / 调整 |
| `SCHEDULE_LOCKED` | 409 | 等间隔预约首场已到点（或全部场次已到点），不可调整 / 取消 |

### 4.1 基础端点

| 方法 路径 | 说明 |
| --- | --- |
| `GET /` | 服务信息与全部路由索引 |
| `GET /health` | `{ ok, status, now, iso }`，用于探活 |
| `GET /clock` | `{ now, iso }`，代理权威时钟 |
| `GET /overview` | 持久化计数：messages / activeMessages / subscriptions / acks / gaps 等 |

### 4.2 发布通知

`POST /messages`

请求体（三种时间表达方式）：

```jsonc
// 1) 立即通知：不给时间 → effectiveAt = 受理时刻
{
  "category": "screen-refresh",          // 可选，默认 "general"；也可自定义任意字符串
  "title": "一号馆主屏刷新：开展欢迎页",  // 必填，≤500 字
  "body": "可选正文",
  "payload": { "hall": "A", "screenId": "A-ENTRANCE-MAIN" }, // 任意 JSON，原样持久化与回传
  "retentionMs": 3600000                 // 可选，覆盖代理默认保留期
}

// 2) 绝对时刻预约（必须 > 代理当前 now）
{ "title": "三号馆投影校准", "category": "device-calibration", "effectiveAt": 1796600046576 }

// 3) 相对延迟预约（delayMs 必须为正）
{ "title": "5 秒后刷新", "delayMs": 5000 }
```

成功：`201` 返回完整通知对象：

```json
{
  "id": "msg_9da44ebf-f2e3-403a-8638-1ba5ce69ab31",
  "seq": 6,
  "kind": "immediate",
  "category": "screen-refresh",
  "title": "…",
  "body": "",
  "payload": { "hall": "A" },
  "acceptedAt": 1796600041572,
  "effectiveAt": 1796600041572,
  "retentionMs": 86400000,
  "status": "active",
  "cancelledAt": null,
  "rescheduleCount": 0,
  "updatedAt": 1796600041572
}
```

> `seq` 是**原发布受理顺序**（与订阅开通共用同一个全局单调计数器），
> 改期后不变，是同一生效时刻的并列排序键。

其它通知端点：

- `GET /messages?category=device-calibration&status=active&limit=100`
  → `{ items: MessageRecord[], count }`，按 `seq DESC`（最新在前），`limit` 1～1000。
- `GET /messages/:id` → 通知对象；不存在 `404`。

### 4.3 改期 / 取消（到点前有效）

```bash
# 改到绝对未来时刻（二选一：effectiveAt 或 delayMs）
curl -X POST http://127.0.0.1:8787/messages/<id>/reschedule \
  -H 'content-type: application/json' \
  -d '{"effectiveAt": 1796600999999}'

# 或相对当前的延迟
curl -X POST http://127.0.0.1:8787/messages/<id>/reschedule \
  -H 'content-type: application/json' -d '{"delayMs": 20000}'

# 取消（重复取消幂等，返回 status=cancelled）
curl -X POST http://127.0.0.1:8787/messages/<id>/cancel
```

规则：代理时钟 `now >= effectiveAt`（**恰好到点也算**）即返回 `409 DUE_LOCKED`，
无论该通知是否已被领取；改期目标必须严格晚于 `now`。成功返回更新后的通知
（`effectiveAt` 改变、`rescheduleCount + 1`、`seq` 不变）。

### 4.4 订阅开通 / 续订

```bash
# 推荐：控制台使用稳定 ID（如 console-screen-01），重启 / 断线后重复调用即续订
curl -X POST http://127.0.0.1:8787/subscriptions \
  -H 'content-type: application/json' \
  -d '{"id":"console-screen-01","name":"一号馆主屏控制台"}'
# 201 首次创建：{ "subscription": {...,"boundaryAt":...,"boundarySeq":...}, "created": true }
# 200 同 ID 已存在：返回原订阅，created=false，边界保持不变

# 等价的 PUT 形式（ID 在路径中）
curl -X PUT http://127.0.0.1:8787/subscriptions/console-screen-01 -d '{"name":"…"}'
```

- `id` 允许 1～128 位字母、数字、`_`、`.`、`-`；不传则代理生成 `sub_<uuid>`。
- `GET /subscriptions` → `{ items: SubscriptionRecord[], count }`。
- `GET /subscriptions/:id` → `SubscriptionStats`：
  `{ subscription, unacked, gaps, deliverableNow }`。

### 4.5 领取（续领）与确认

```bash
# 领取一批（limit 默认 10，最大 200）
curl -X POST http://127.0.0.1:8787/subscriptions/console-screen-01/claim \
  -H 'content-type: application/json' -d '{"limit": 10}'
```

响应（**缺口在前，通知在后**）：

```json
{
  "claimedAt": 1796600046000,
  "gaps": [
    { "id": "msg_…", "seq": 3, "category": "device-calibration",
      "title": "…", "effectiveAt": 1796599000000, "expiredAt": 1796599100000 }
  ],
  "messages": [ { "id": "msg_…", "seq": 6, "…": "完整通知对象" } ]
}
```

- `gaps`：该订阅可见、未确认、已过保留期且本次首次报告的通知；代理已把它们持久化登记，
  之后不再重复出现在 `gaps` 中（可在 `GET /subscriptions/:id/gaps` 查历史）。
  控制台应先把缺口上报给运维 / 记录日志（示例客户端打印 `⚠ 缺口报告`）。
- `messages`：当前已到点且仍在保留期内、未确认、未登记缺口的通知，
  严格按 `(effectiveAt, seq)` 升序，最多 `limit` 条。
- `claim` 不推进游标、不创建租约：**未 `ack` 的消息下次 claim 仍会返回**，
  因此断线 / 崩溃重启后用同一订阅 ID 续领即可。

逐条确认：

```bash
curl -X POST http://127.0.0.1:8787/subscriptions/console-screen-01/ack \
  -H 'content-type: application/json' -d '{"messageId":"msg_…"}'
# { "ok": true, "messageId": "msg_…", "ackedAt": 1796600047000, "duplicated": false }
# 重复确认 → duplicated: true（幂等）
```

缺口历史：`GET /subscriptions/:id/gaps` → `{ items: GapRecord[], count }`。

### 4.6 TypeScript 客户端（`BrokerClient`）

`src/client.ts` 提供 `BrokerClient`（`fetch` 封装），示例与测试均在使用：

```ts
import { BrokerClient } from './src/client.ts';

const broker = new BrokerClient('http://127.0.0.1:8787');
await broker.ensureSubscription({ id: 'console-screen-01' });

while (true) {
  const { gaps, messages } = await broker.claim('console-screen-01', 10);
  for (const g of gaps) console.error('缺口:', g.title, g.expiredAt); // 先报告
  for (const m of messages) {
    // 1. 按 m.seq / m.id 做幂等的屏幕刷新 / 校准业务
    await broker.ack('console-screen-01', m.id);                     // 2. 逐条确认
  }
  await new Promise((r) => setTimeout(r, 500));
}
```

也可以用任意语言的 HTTP 客户端接入（Python `requests`、curl 等）。

### 4.7 设备校准：有限场次等间隔预约（系列）

设备校准常需要“一次预约、按固定间隔重复有限次”。代理把整组场次建模为**一个等间隔预约
（schedule）**：创建时只持久化一行，场次在领取时才懒物化，因此创建 / 调整 / 取消 / 重启的
前台开销都与场次数无关。

`POST /schedules`

```jsonc
{
  "title": "三号馆投影周期校准",          // 必填，≤500 字
  "category": "device-calibration",       // 可选，默认 general
  "body": "可选正文",
  "payload": { "deviceId": "PJ-3F-02" },  // 任意 JSON，每场原样回传
  "delayMs": 60_000,                      // 首场：effectiveAt / delayMs 二选一，必填，必须严格晚于代理当前
  "intervalMs": 30_000,                   // 必填，相邻两场间隔（正毫秒）
  "count": 4,                             // 必填，总场次数（1–50000 的有限整数）
  "retentionMs": 3_600_000                // 可选，每场各自的保留期；缺省用代理默认值
}
```

场次生效时刻为 `firstEffectiveAt + k * intervalMs`（`k = 0 … count-1`）。成功返回
`201` 与预约对象（注意只占**一个**全局受理序号 `seq`）：

```json
{
  "id": "sch_8f1c…",
  "seq": 12,
  "title": "…",
  "acceptedAt": 1796600041572,
  "firstEffectiveAt": 1796600101572,
  "intervalMs": 30000,
  "totalCount": 4,
  "retentionMs": 3600000,
  "status": "active",
  "cancelledAt": null,
  "adjustCount": 0,
  "materializedCount": 0,
  "remainingCount": 4,
  "nextDueAt": 1796600101572
}
```

其余系列端点：

| 方法 路径 | 说明 |
| --- | --- |
| `GET /schedules?status=active&limit=100` | 预约列表（按 `seq DESC`） |
| `GET /schedules/:id` | 预约详情（含 `materializedCount` / `remainingCount` / `nextDueAt`） |
| `POST /schedules/:id/adjust` | 未到点调整：`{ effectiveAt? \| delayMs?, intervalMs? }`，至少给一个；**只改首场与间隔，剩余次数照旧** |
| `POST /schedules/:id/cancel` | 未到点全部取消；重复取消幂等 |

规则（与单条通知共用同一套时间 / 顺序 / 保留期语义）：

1. **首场必须严格晚于代理当前时刻**，否则 `400 PAST_TIME`；`intervalMs` 必须为正、
   `count` 必须为有限正整数，否则 `400 VALIDATION`。
2. **未到点可调整、可全部取消**：代理时钟 `now < firstEffectiveAt` 才允许。调整只改首场与
   间隔，`totalCount` 不变（剩余次数照旧），`seq` 也不变。
3. **首场到点即锁定**：`now >= firstEffectiveAt`（恰好到点也算，即使一场都没被领取）后，
   调整 / 取消一律 `409 SCHEDULE_LOCKED`；已取消的调整返回 `409 CANCELLED`。已经到点的场次
   永远按原计划处理，无法撤回。
4. **每场都是独立通知**：按各自生效时刻划定订阅可见范围、独立 `ack`、独立计算保留期
   （`effectiveAt + retentionMs`），过期未确认照常登记为缺口（`sch_xxx#occ-k`）。
5. **与单条通知按 `(effectiveAt, seq)` 合并排序**：所有场次沿用所属预约的受理序号 `seq`，
   因此同刻仍按原发布受理顺序排列；调整首场 / 间隔后该规则不变。
6. **不预展开**：创建时 `messages` 表没有任何场次行；首次领取到点后，代理用一条递归 CTE
   集合式地只物化“已到点”的场次（确定性主键 `sch_<id>#occ-<k>`，幂等）。所以限量领取
   绝不会先展开全部未过期场次，停机跨过任意多个生效点重启后也能续领。

### 4.8 TypeScript 客户端

## 5. 排序与开通边界的精确定义

设代理对每个受理事件（发布、新订阅开通）分配全局单调序号 `accept_seq`，
并在受理瞬间采样代理时钟。

- 通知 `m` 的投递排序键：`K(m) = (m.effectiveAt, m.seq)`（字典序，时间优先、受理顺序次之）。
- 订阅 `s` 开通时记录边界键：`B(s) = (s.boundaryAt, s.boundarySeq)`。
- 通知对订阅 `s` 可见，当且仅当 `K(m) > B(s)`。

由此精确得到题目要求的全部边界行为：

1. **立即发布与订阅开通同一毫秒**：若发布先受理（`m.seq < s.boundarySeq` 且时间相等），
   则 `K(m) < B(s)` → 新订阅收不到（受理顺序划界）；若订阅先开通（`s.boundarySeq < m.seq`），
   则 `K(m) > B(s)` → 收到。
2. **开通时已到点的通知**（`m.effectiveAt <= s.boundaryAt`）：时间更小或同刻序号更小
   （旧发布序号必然小于开通序号）→ 归入历史，不投递。
3. **开通前已预约但未到点的通知**（`m.effectiveAt > s.boundaryAt`）：无论 `seq` 大小都可见，
   到点后投递。
4. **改期**只改 `effectiveAt`，`seq` 永远保留“原发布受理顺序”，
   因此改到同一时刻的多条通知仍按最初发布顺序排列。
5. **等间隔预约的场次**在物化时沿用所属预约的 `seq`（不新占受理序号），因此同刻的
   场次与单条通知仍按最初的发布受理顺序排列；调整首场 / 间隔只改生效时刻，`seq` 不变。

测试 `test/broker.test.ts` 的「投递按生效时刻排序…」用 `FakeClock` 对上述每一种情形
做了确定性断言。

---

## 6. 持久化、重启与性能设计

### 6.1 存储模型（SQLite，`data/broker.db`）

- `meta(key,value)`：全局 `accept_seq` 计数器、种子标记。
- `messages`：通知主表，索引 `(effective_at, seq)` 支撑投递排序。等间隔预约物化出的场次
  也落在本表（`series_id` / `occurrence_index` 标注归属），并共用所属预约的 `seq`，
  因此 `seq` 为非唯一索引；独立通知的 `seq` 仍各自唯一。
- `schedules`：等间隔预约主表，一行代表有限个等间隔场次（首场、间隔、总次数、保留期、
  状态）；`idx_schedules_status_first` 支撑到点物化扫描。
- `subscriptions`：订阅与边界键。
- `acks(sub_id, msg_id, acked_at)`：联合主键，确认幂等。
- `gap_reports(sub_id, msg_id, reported_at)`：联合主键，缺口只报告一次。

旧库（`messages.seq` 带 UNIQUE、无系列列）在首次打开时自动迁移：单事务内重建表结构、
保留全部数据并补齐索引。

连接启用 `journal_mode=WAL`、`synchronous=NORMAL`、`busy_timeout=5000`、外键；
每个受理事务 `BEGIN IMMEDIATE` + 提交。Node 的 `node:sqlite` 为同步 API，
而 `Broker` 的每个公开方法只开一个事务且事务体内无 `await`，所以单进程事件循环下
并发 HTTP 请求的事务不会互相穿插。

### 6.2 重启语义

- 所有状态在事务提交时落盘（WAL）。重启后 `accept_seq` 继续递增，不回退、不重复。
- 控制台用同一订阅 ID 调用开通接口 → 取回原边界；`claim` 自动返回所有未确认且仍在保留期内的通知。
- 停机期间到点的预约**不需要任何补偿扫描**：重启后首次 `claim` 的 SQL 用
  `effective_at <= now AND effective_at + retention_ms > now` 即时判定。
- 等间隔预约同样无补偿扫描：重启后首次 `claim` 在同一事务内用递归 CTE 把所有
  `effectiveAt <= now` 的场次幂等物化（确定性主键 `sch_<id>#occ-<k>`），随后进入与单条
  通知完全相同的领取 / 缺口路径。

### 6.3 为什么前台开销不随到点积压增长

代理**不注册任何 per-message 定时器，也不在启动时加载 / 翻转积压**：

- 发布（立即）：时钟采样 → 事务内 `UPDATE meta` 取序号 + `INSERT messages` → 提交，
  复杂度 O(索引插入)，与表中到点积压条数无关。
- 开通订阅：按 ID 查一次 + 取序号 + 插入一行，同样 O(1) 量级。
- 创建 / 调整 / 取消等间隔预约：只读写 `schedules` 单行，**与 `count`（场次数）无关**，
  不预展开任何场次。
- 领取：先一条递归 CTE 集合式物化“本次新到点”的场次（带 `LIMIT` 硬上界、幂等），
  再一条带索引范围与 `LIMIT` 的有序查询（+ 一条集合式缺口 `INSERT…SELECT`）；
  返回量受 `limit` 与实际缺口数约束，首批限量领取不会展开全部未过期场次。
  缺口登记是单条集合 SQL，800 条实测约 3ms。

性能测试（`EB_PERF_N=3000`、`EB_SERIES_N=2000`，可按需加压）实测（本机）：

```
[perf-backlog] N=3000 造数=244ms 重启打开=0.8ms claim5=1.93ms
               发布 max/avg=1.02/0.13ms 开通 max/avg=0.07/0.04ms
[series-perf] N=2000 创建≈0.06ms 调整≈0.03ms 取消≈0.06ms 重启打开≈1.4ms 首批claim5≈5.5ms
[gap-scale] N=800 缺口登记+领取耗时=4.1ms
```

测试对这些前台操作设置了宽松但有效的上界（重启 <3s、单次发布/开通 <500ms、首批领取 <500ms）。

### 6.4 备份与运维

- 备份：停止代理后复制 `data/broker.db`（及 `-wal`、`-shm`），或用
  `sqlite3 data/broker.db ".backup backup.db"` 在线备份。
- 想从零开始：`npm run seed:reset`（删除库文件并重新灌种子），或直接删除 `data/broker.db*` 后启动（自动建库）。
- 缺口运维：`GET /subscriptions/:id/gaps`；过期通知本身不再投递，也不会阻塞后续通知
  （领取查询以保留期条件过滤，缺口单独成组返回）。

---

## 7. 测试

```bash
npm test                 # 26 个测试，spec 可读输出，本机约 10 秒
npm run typecheck        # 可选：TypeScript 严格类型检查（需先 npm install devDeps）
```

| 文件 | 数量 | 覆盖 |
| --- | --- | --- |
| `test/broker.test.ts` | 17 | 时钟与立即生效、未来时间校验、`(effectiveAt,seq)` 排序与边界四种情形、取消/改期锁定与目标校验、领取/确认/幂等/隔离/续领、保留期与缺口优先/一次报告、重启持久与序号连续、缺口重启保留、3000 条积压性能、800 条缺口集合处理；等间隔预约的创建校验与不预展开、逐场投递/独立确认/保留期缺口、与单条通知同序合并（含调整后）、调整/取消/到点锁定、订阅边界与隔离、同库重启续领、2000 场次前台性能 |
| `test/http.test.ts` | 9 | 真实 CLI 子进程黑盒：基础端点、完整链路、错误码映射、真实时钟锁定（250ms 延迟 + 等待）、HTTP 短保留缺口（700ms + 等待）、8 控制台 × 40 条并发且顺序等于受理顺序、真实杀进程后同库重启续领与停机预约投递；等间隔预约 HTTP 全链路（校验/调整/锁定错误码/逐场确认）、真实进程重启跨越多生效点后续领 |

测试使用 `os.tmpdir()` 下的独立临时 SQLite 文件与随机端口，结束自动清理；
HTTP 测试通过 `test/helpers.ts` 拉起 `node src/cli.ts --port 0` 并解析
`BROKER_READY` 行获得实际端口。可用环境变量 `EB_PERF_N` / `EB_GAP_N` / `EB_SERIES_N`
调整压测规模。

最近一次完整运行结果：**tests 26 / pass 26 / fail 0，duration ≈ 10s**（含约 2.6s 真实时钟等待）。

---

## 8. 目录结构

```
/workspace
├── package.json              # 脚本：start / seed / seed:reset / demo:* / test / typecheck
├── tsconfig.json             # 严格模式（仅类型检查用；运行靠 Node 类型擦除）
├── README.md                 # 本文件（启动与接口说明）
├── data/
│   └── broker.db             # 自带种子数据（npm run seed 生成；WAL 模式）
├── examples/
│   ├── seed-notifications.json   # 展馆场景自带数据（7 条通知 + 示例订阅）
│   ├── console-demo.ts          # 控制台参考实现：订阅→claim→缺口报告→逐条 ack
│   └── publish-demo.ts           # 发布演示：立即 + 两条预约
├── src/
│   ├── clock.ts              # BrokerClock / SystemClock / FakeClock（代理时钟）
│   ├── types.ts              # 领域类型、请求类型、BrokerError 错误码
│   ├── storage.ts            # node:sqlite 连接、schema/旧库迁移、WAL、事务封装、行映射
│   ├── broker.ts             # 核心规则：发布/改期/取消/等间隔预约/订阅/claim/ack/缺口/统计
│   ├── http.ts               # node:http 路由、JSON 编解码、错误映射、CORS
│   ├── client.ts             # BrokerClient（fetch），示例与测试共用
│   ├── cli.ts                # 启动入口：参数/环境变量、信号优雅停机、BROKER_READY
│   └── seed.ts               # 读取 examples JSON 灌入自带数据
└── test/
    ├── helpers.ts            # 临时目录、启动/停止真实 CLI 子进程
    ├── broker.test.ts        # 核心语义 + 持久化重启 + 性能（FakeClock，确定性）
    └── http.test.ts          # 端到端 HTTP + 并发 + 真实进程重启
```

---

## 9. 接入注意事项与边界

- **投递语义为 at-least-once**：`claim` 不确认就会重复返回；控制台应在业务处理成功后再 `ack`，
  并利用通知 `id` / `seq` 对屏幕刷新、校准指令做幂等去重。
- 定位为**本机/可信内网的本地代理**，默认只监听回环地址，未内置鉴权与 TLS；
  不要直接暴露到公网。多个控制程序是并发的 **HTTP 客户端**；代理本身为单实例
  （SQLite 单文件由该代理独占写连接）。
- 时钟使用代理所在机器的系统时钟；预约时刻以代理 `GET /clock` 为准，
  控制台不要用本机时钟计算绝对 `effectiveAt`（可改用 `delayMs`）。
- `node:sqlite` 在 Node 22 中为实验模块，npm 脚本已加
  `--disable-warning=ExperimentalWarning`；生产建议固定 Node 小版本（已在 v22.23.4 验证）。
