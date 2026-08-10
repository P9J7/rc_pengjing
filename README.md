# rc_pengjing

一个内部「可靠 HTTP 通知投递代理」:业务系统把「一个完整的外部 HTTP 请求
(url + header + body)」提交给它,由它异步、尽力可靠地投递到外部供应商 API,
提供 **at-least-once** 语义。业务方不关心返回值,只要求「不丢」。

## 一、设计文档(建议按此顺序阅读)

| 文档 | 内容 |
|------|------|
| `docs/requirements.md` | 需求(作业原题) |
| `docs/design.md` | **核心**:问题理解、架构、系统边界、可靠性与关键取舍 |
| `docs/plan.md` | 实现规格、消息契约、目录结构、退避/去重细节 |
| `docs/AI_USAGE.md` | AI 使用说明:哪里帮了忙、哪些建议未采纳、哪些决策自己做 |

接口契约见 `api/openapi.yaml`。若只看一份,请看 `docs/design.md`。

## 二、项目结构

```
api/openapi.yaml                 # 对外 HTTP 接口契约(OpenAPI)
configs/config.yaml              # 应用配置(时长/退避/后端地址/demo 开关)
deploy/                          # 部署:docker-compose + rocketmq/broker.conf
cmd/
├── standalone/                  # 内存单进程版(演示,零依赖)
├── service/                     # 生产·受理侧(producer-only)
└── worker/                      # 生产·投递侧(consumer)
internal/
├── domain/                      # 实体 Message + 端口接口 Queue/Dedup(接口缝)
├── biz/                         # 用例:accept(入队)、deliver(投递判定/退避)
├── transport/http/              # gin 路由 + handler + 健康检查 + 假供应商端点
├── data/                        # 适配器:queue/{memory,rocketmq}、dedup/{memory,redis}
├── conf/                        # 配置结构与加载
└── app/                         # 生产装配层(ForService / ForWorker)
scripts/                         # run-standalone-demo.sh、verify-split-deploy.sh
```

分层依赖方向:`transport → biz → domain ← data`,`app`/`cmd` 负责装配。业务层(biz)
不依赖任何具体中间件,仅依赖 `domain` 的端口接口——这是两个版本得以共用同一套业务
代码的关键。

## 三、两个版本(彻底隔离)

系统按部署形态提供两个入口,二者**仅通过 `domain.Queue`/`domain.Dedup` 接口耦合**,
业务代码零改动:

- **内存版 `cmd/standalone`**:内存队列 + 内存去重,受理与投递同进程,零外部依赖。
  直接装配内存实现,不经过 `internal/app`。
- **生产版 `cmd/service` + `cmd/worker`**:RocketMQ + Redis,受理与投递拆成两个
  独立进程各自扩容,共用 RocketMQ 协调,经 `internal/app` 的 `ForService`/`ForWorker` 装配。

**为什么这么分?**

1. **开箱即跑**:评审者「装个 Go 就能跑」验证核心逻辑,无需 docker、无需忍受
   RocketMQ(JVM、约 1GB 内存、启动慢)的运行门槛。
2. **不把角色在架构上焊死**:受理与投递本应能独立扩容。用接口缝隔离后,内存版为了
   演示装在一个进程,生产版在**同一接口缝**上拆成两个部署单元——这证明了「接口缝」
   不是空谈,而非用内存实现掩盖真实架构。
3. **配置与依赖不互相污染**:内存版不该背负任何生产参数,故按版本拆目录而非用启动
   开关在一个入口里切后端。

下面分别展开两个版本如何运行与观察。

### 3.1 内存版:快速运行(唯一依赖:Go 1.22+)

```bash
make run     # = go run ./cmd/standalone -conf configs/config.yaml,监听 :8000
make test    # 关键路径单测
make help    # 查看全部可用命令
```

内存版用**内存**实现队列与去重,配置只读 `configs/config.yaml` 的少量字段。

**一键看懂各场景(推荐)**:服务内置一组「假供应商」端点(`/demo/*`),配合分角色
日志前缀,无需任何外部系统即可观察每种场景的处理方式:

```bash
# 终端 A:启动内存版并观察日志
make run

# 终端 B:依次触发 6 种场景
make demo    # = ./scripts/run-standalone-demo.sh
```

日志前缀:`[accept]` 受理 · `[deliver]` 投递 · `[vendor]` 假供应商 · `[DLQ]` 死信。

覆盖的场景与预期处理:

- **场景1 成功(2xx)**:一次投递成功 → `SUCCESS` 并写去重标记。
- **场景2 参数错(4xx)**:不可重试 → 直接 `DLQ`,不做无谓重试。
- **场景3 抖动后恢复(500×2→200)**:`RETRY` 按退避重投,恢复后 `SUCCESS`。
- **场景4 持续故障(一直 500)**:重试耗尽 → 进 `DLQ`。
- **场景5 非法请求(缺 url)**:受理侧直接 `400` 拒绝,不入队。
- **场景6 去重**:重复提交已成功的 `notification_id` → `SKIP`(命中完成标记)。

典型日志片段:

```
[accept]  ACCEPTED key=b:flaky-1 -> enqueued (max_retries=6)
[deliver] DELIVER  key=b:flaky-1 attempt=1/7 POST .../demo/flaky?...
[vendor]  /demo/flaky   -> 500 (attempt 1/2 failing)
[deliver] RETRY    key=b:flaky-1 reason=retryable(status 500) -> re-enqueue in 1s (next attempt 2/7)
...
[deliver] SUCCESS  key=b:flaky-1 attempt=3 -> mark done (dedup written)

[deliver] DLQ      key=b:down-1 reason=retries-exhausted(status 500) attempts=4 -> dead-letter
[DLQ]     key=b:down-1 retries=3 last_error="status 500" ...  <== 需人工介入
```

### 3.2 生产版:拆分部署(RocketMQ + Redis)

```bash
make deps                         # 起 RocketMQ + Redis(docker)
make service                      # 受理侧,:8000,producer-only
make worker                       # 投递侧,consumer + Redis 去重
```

配置在 `configs/config.yaml`(RocketMQ 端点、Redis 地址、退避档、demo 开关等)。
service 默认挂载 `/demo/*` 假供应商端点,方便实际部署后由检查人验证投递链路。

一键验证生产版(两进程 + 真实中间件):

```bash
make verify                       # = ./scripts/verify-split-deploy.sh
```

脚本自动起依赖、分别启动 service 与 worker、复现成功 / 退避重试 / 死信场景,并从
worker 日志确认在真实中间件上成立(需本机装 docker;设 `CLEANUP=1` 结束时拆除容器)。
已在真实 RocketMQ 5.3 + Redis 7 上验证通过:退避重投均经 RocketMQ 延迟消息真实投递,
prod-ok→SUCCESS、prod-flaky→RETRY×2→SUCCESS、prod-down→RETRY×3→DLQ、重复提交→SKIP。

> **前置:镜像拉取**
> 首次运行需从 Docker Hub 拉取 RocketMQ / Redis 镜像。受限网络可能拉不动,需自行
> 配置 Docker 镜像加速器(`~/.docker/daemon.json` 的 `registry-mirrors`)后重启 Docker。

## 四、手动提交一条通知

接口契约见 `api/openapi.yaml`。

```bash
curl -XPOST localhost:8000/api/v1/notifications -d '{
  "biz_id": "order-service",
  "notification_id": "uuid-1",
  "target": {
    "url": "https://vendor.example.com/webhook",
    "method": "POST",
    "headers": {"Authorization": "Bearer xxx"},
    "body": "{\"status\":\"paid\"}"
  }
}'
# => 202 {"accepted":true,"notification_id":"uuid-1"}
```

## 五、投递语义

- **at-least-once**:不丢优先于不重(跨外部副作用无法原子化)。
- 瞬时失败(5xx / 408 / 429 / 超时 / 连接失败)→ 指数退避重投。
- 明确不可重试(其余 4xx)→ 直接进死信,不做无谓重试。
- 重试耗尽 → 进死信留痕。
- 去重:Redis/内存「完成标记」**成功后才写**,挡重试重复(尽力,非强保证)。
