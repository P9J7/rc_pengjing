# 实施计划 / 上下文交接文档(plan.md)

> 目的:任何一个新对话 / 新开发者只读本文件,即可完整理解需求背景、设计决策与
> 实现规格,并直接开始编码。无需回溯此前的讨论过程。

---

## 0. 一句话概述

实现一个内部「可靠 HTTP 通知投递代理」:业务系统把「一个完整的外部 HTTP 请求」
提交给它,它异步、可靠地投递到目标地址,提供 **at-least-once** 语义。
技术栈:MVP 内存版为 **Go + gin + 内存实现**(零依赖);生产版为 **RocketMQ + Redis**(已实现,见第 4 节)。

## 1. 需求背景(来自作业)

- 企业内多个业务系统在关键事件(注册成功、付款成功、下单等)时,需调用外部供应商
  的 HTTP(S) API 发通知。
- 不同供应商:请求地址不同,Header/Body 格式不同。
- 业务系统**不关心返回值**,只要求通知被**稳定、可靠地送达**。
- 目标:设计并实现一个内部服务,接收提交的外部 HTTP 通知请求并尽可能可靠投递。

## 2. 目标与非目标

### 目标(In Scope)
- 接收业务方提交的通知请求并持久化,受理后立即返回(不等投递结果)。
- 可靠投递:重试 + 指数退避 + 死信兜底,确保不丢。
- 多实例协调(依赖 MQ consumer group)。
- 透传业务方构造好的 url / headers / body,屏蔽供应商差异。
- 尽力去重(完成标记),降低重复投递概率。

### 非目标(Out of Scope,不实现)
- ❌ 投递结果查询 / 对账视图 / DB 状态表(业务方不关心返回值)。
- ❌ 精确一次语义、分布式事务(原理不可达,过度)。
- ❌ 调用前并发锁 SET NX(性价比低)。
- ❌ 代业务方构造请求内容、理解供应商语义。
- ❌ 死信自动重投 UI/调度(MVP 人工介入)。

## 3. 关键设计决策(已定,勿推翻)

| 决策 | 结论 | 理由 |
|------|------|------|
| 投递语义 | at-least-once | 跨外部副作用无法原子,不丢 > 不重 |
| 骨架中间件 | RocketMQ | 原生延迟消息/消费重试/死信/consumer group |
| 退避实现 | RocketMQ 定时(延迟)消息重投 | 保留自定义退避曲线,免 pause/resume |
| 多实例协调 | consumer group,零自造 | broker 天然分片 + 故障转移 |
| 去重 | Redis 完成标记,**成功后才写** | 挡重试重复;失败不写以免误跳过丢消息 |
| DB 状态表 | 不做 | 无查询需求;DB 救不了外部副作用重复 |
| 并发锁 | 不做 | 仅防 rebalance 瞬间,归宿同为供应商兜底 |

## 4. 技术栈

> MVP 与生产形态的取舍详见 `design.md` 第五节。要点:接口缝(`domain.Queue`/
> `domain.Dedup`)不变,MVP 用内存实现以零外部依赖运行,生产换 RocketMQ/Redis。

### MVP 实现(本仓库)
- 语言:**Go 1.22+**
- HTTP 框架:**gin**(轻量、免代码生成)
- MQ / 去重:**内存实现**(channel 队列 + `time.AfterFunc` 延迟 + TTL map)
- HTTP 投递客户端:标准库 `net/http`(配置超时)
- 内存版入口 `cmd/standalone`,`go run` 即跑

### 生产后端(已实现,默认关闭)
- MQ:**Apache RocketMQ 5.x**(`internal/data/queue/rocketmq.go`,gRPC 客户端,定时消息退避/独立死信 topic/consumer group)
- 去重:**Redis 7**(`internal/data/dedup/redis.go`,`SET EX` / `EXISTS`)
- 通过 `cmd/service` + `cmd/worker` 拆分部署;`make deps` 起依赖(docker)
- 受理与投递为两个独立进程,共用 RocketMQ 协调,各自扩容(接口缝不变)

## 5. 数据结构与消息契约

### 5.1 业务方提交请求(HTTP API,契约见 `api/openapi.yaml`)

```
POST /api/v1/notifications
Content-Type: application/json

{
  "biz_id": "order-service",              // 业务方标识(必填)
  "notification_id": "uuid-from-caller",  // 通知唯一 id,幂等/去重键(必填)
  "target": {
    "url": "https://vendor.example.com/webhook",  // 必填
    "method": "POST",                              // 默认 POST
    "headers": { "Authorization": "Bearer xxx" },  // 透传
    "body": "{...}"                                // 原样透传(字符串)
  },
  "max_retries": 6                        // 可选,缺省用系统默认
}
```

响应(受理成功即返回,不代表投递成功):
```
202 Accepted
{ "accepted": true, "notification_id": "uuid-from-caller" }
```

### 5.2 MQ 消息体(主 topic,JSON 序列化)

```json
{
  "biz_id": "order-service",
  "notification_id": "uuid-from-caller",
  "url": "...",
  "method": "POST",
  "headers": { "...": "..." },
  "body": "...",
  "retry_count": 0,
  "max_retries": 6,
  "first_enqueue_time": 1700000000000
}
```

### 5.3 Redis 键

- 完成标记:`done:{biz_id}:{notification_id}` → value `"1"`,TTL = 7 天(可配)。

## 6. 组件规格

### 6.1 接入服务 service(`internal/transport/http` + `internal/biz` 受理用例)

- 路由 `POST /api/v1/notifications`(gin);接口契约见 `api/openapi.yaml`。
- 校验:biz_id、notification_id、target.url 非空;url 合法 http/https;method 合法。
- 组装 `domain.Message` → 通过 `domain.Queue.Publish` 入队 → 返回 202。
- 入队失败 → 返回 5xx,让业务方重试(不吞错)。
- **不查询、不落 DB、不等投递结果。**

### 6.2 投递服务 worker(`internal/biz` 投递用例 + `internal/data/queue` 消费者)

消费主 topic `notify-main`,消费者组 `notify-delivery-group`。单条消息逻辑:

```
1. key = done:{biz_id}:{notification_id}
2. if redis.Exists(key): 返回 ConsumeSuccess(重试重复,跳过)
3. 发起 HTTP:按 method/url/headers/body,设置连接与响应超时(如 3s / 10s)
4. 判定结果:
   - 2xx                          → SUCCESS
   - 4xx(408 / 429 除外)         → NON_RETRYABLE
   - 5xx / 408 / 429 / 超时 / IO  → RETRYABLE
5. 分支:
   - SUCCESS:       redis.Set(key, "1", 7d); ConsumeSuccess
   - NON_RETRYABLE: 投递到死信 topic; ConsumeSuccess
   - RETRYABLE:
       if retry_count >= max_retries: 投递到死信 topic; ConsumeSuccess
       else: retry_count++,发送延迟消息回主 topic(按 retry_count 选延迟档);
             ConsumeSuccess
```

**要点**:消费方始终返回 `ConsumeSuccess`(即 ack),重试通过「重新投递延迟消息」
实现,**不依赖 RocketMQ 自带的消费失败重试**,以获得可控的退避曲线。

### 6.3 退避策略

RocketMQ 5.x 支持任意延迟时间(4.x 用 delayLevel)。退避档(示例,可配):

| retry_count | 延迟 |
|------------|------|
| 1 | 10s |
| 2 | 30s |
| 3 | 1min |
| 4 | 5min |
| 5 | 30min |
| 6 | 2h |
| >6 | 进死信 |

### 6.4 死信

- 死信 topic:`notify-dlq`。
- 进入死信时附带最后一次失败原因、retry_count、时间戳,便于排查。
- MVP 不做自动重投;仅保证死信可被人工查看/手动重投(可写一个简单 CLI 或
  内部接口把死信消息重新投递到主 topic)。

## 7. 配置(configs/config.yaml,实际)

```yaml
server:
  addr: ":8000"
  demo: true            # 挂载 /demo/* 假供应商端点(生产可置 false)
delivery:
  workers: 4
  request_timeout: 10s
  backoff: [1s, 2s, 4s, 8s, 16s, 32s]   # 演示短档;生产建议 [10s,30s,1m,5m,30m,2h]
dedup:
  kind: redis           # redis | memory
  ttl: 168h
rocketmq:
  endpoint: 127.0.0.1:8080
  consumer_group: notify-delivery-group
  topic_main: notify-main
  topic_dlq: notify-dlq
redis:
  addr: 127.0.0.1:6379
  password: ""
  db: 0
```

各入口按需取用:standalone 用 `server`/`delivery`(内存);service 用 `server`/`rocketmq`;
worker 用 `delivery`/`dedup`/`rocketmq`/`redis`。时长支持 Go duration 写法。

## 8. 目录结构(实际)

```
rc_pengjing/
├── README.md  Makefile  go.mod
├── api/openapi.yaml                 # 对外 HTTP 接口契约(OpenAPI)
├── configs/config.yaml              # 应用配置(时长/退避/后端地址/demo 开关)
├── deploy/                          # docker-compose.yml + rocketmq/broker.conf
├── cmd/
│   ├── standalone/main.go           # 内存版:同进程 accept+deliver,零依赖
│   ├── service/main.go              # 生产·受理侧:HTTP + producer-only(rocketmq)
│   └── worker/main.go               # 生产·投递侧:consumer + 去重(rocketmq)
├── docs/                            # requirements / design / plan / AI_USAGE
├── scripts/                         # run-standalone-demo.sh、verify-split-deploy.sh
└── internal/
    ├── domain/domain.go             # Message + Queue/Dedup 端口接口(接口缝)
    ├── biz/                         # 用例:accept.go(入队)、deliver.go(投递判定/退避)
    ├── transport/http/              # gin server + handler + 健康检查 + 假供应商端点
    ├── data/
    │   ├── queue/{memory,rocketmq}.go   # Queue 适配器
    │   └── dedup/{memory,redis}.go      # Dedup 适配器
    ├── conf/conf.go                 # 配置结构与 YAML 加载
    └── app/app.go                   # 生产组装层:ForService / ForWorker(内存版不经此)
```

> 分层依赖:`transport → biz → domain ← data`,`app`/`cmd` 装配。两版彻底隔离:
> 内存版 `cmd/standalone` 直接装配内存实现;生产版 `cmd/service` + `cmd/worker` 经
> `internal/app` 装配 RocketMQ+Redis。业务层不感知具体实现。`make verify` 一键验证。

## 9. 实施里程碑

1. **M1 骨架**:Go module + gin 工程;`domain` 端口接口(Queue/Dedup)与内存适配器;
   `cmd/standalone` 零依赖跑通。
2. **M2 接入链路**:transport 校验 + biz 组装 + `Queue.Publish` 入队;单测。
3. **M3 投递链路**:consumer + biz.deliver(HTTP 发送 + 结果判定);
   用内置 `/demo/*` 假供应商验证 2xx / 4xx / 5xx。
4. **M4 重试与死信**:backoff + 延迟消息重投 + 死信投递;验证退避与耗尽进死信。
5. **M5 去重**:dedup 完成标记;验证重复消息被跳过、失败不写标记。
6. **M6 生产后端与文档**:RocketMQ/Redis 适配器 + `cmd/service`/`cmd/worker` 拆分部署;
   `make verify` 一键验证;补齐 README / design / AI_USAGE。

## 10. 测试要点

- 接入:非法请求被拒(缺字段 / 非法 url);MQ 发送失败返回 5xx。
- 投递:2xx→成功写标记;4xx→直接死信;5xx/超时→退避重投。
- 退避:retry_count 递增,延迟档正确;超过 max_retries 进死信。
- 去重:已完成标记的消息被跳过;**失败的消息不写标记,可被后续重试**。
- 幂等:同一 notification_id 多次投递,成功后仅有一次「已完成」状态。

## 11. 验收标准(MVP 完成定义)

- [ ] 业务方可提交通知,服务受理后立即返回 202。
- [ ] 瞬时失败的通知会按退避自动重试并最终成功(mock 供应商恢复后)。
- [ ] 长期失败的通知在重试耗尽后进入死信 topic。
- [ ] 4xx 不可重试通知直接进死信,不做无谓重试。
- [ ] 重试链路中不会因去重标记误跳过导致「丢消息」。
- [ ] README / design / plan / AI_USAGE 四份文档齐全。

## 12. 已知取舍与边界(交接给实现者)

- at-least-once:**允许重复**。若供应商不幂等且重复代价高,需业务方或供应商侧解决,
  或后续引入 DB 唯一约束(非本期)。
- 无投递结果查询:业务方需要对账时,查 DLQ 或后续演进。
- Redis 完成标记有 TTL(7d),超期后的极晚重复不再被本地拦截 —— 依赖供应商幂等。
- 内存版用内存队列/去重,同进程跑通;进程重启会丢在途消息(见 design.md)。
  生产版 `cmd/service` + `cmd/worker` 用 RocketMQ/Redis 拆分部署,独立扩容,接口缝不变。