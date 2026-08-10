#!/usr/bin/env bash
# 生产拆分部署验证:cmd/service(受理,producer-only)与 cmd/worker(投递,consumer)
# 作为两个独立进程运行,共用 RocketMQ + Redis,证明接口缝可跨进程拆分。
#
# 前置:docker + Go。用法:./scripts/verify-split-deploy.sh
set -euo pipefail
cd "$(dirname "$0")/.."

BASE="${BASE:-http://localhost:8000}"
CONF="${CONF:-configs/config.yaml}"
SVC_LOG="$(mktemp -t notifyd-svc.XXXXXX.log)"
WRK_LOG="$(mktemp -t notifyd-wrk.XXXXXX.log)"

COMPOSE="deploy/docker-compose.yml"
if command -v docker-compose >/dev/null 2>&1; then DC="docker-compose -f $COMPOSE"; else DC="docker compose -f $COMPOSE"; fi

cleanup() {
  [ -n "${SVC_PID:-}" ] && kill "$SVC_PID" 2>/dev/null || true
  [ -n "${WRK_PID:-}" ] && kill "$WRK_PID" 2>/dev/null || true
  [ "${CLEANUP:-0}" = "1" ] && { echo ">> 拆除依赖容器"; $DC down -v || true; }
  echo ">> 日志: service=$SVC_LOG  worker=$WRK_LOG"
}
trap cleanup EXIT

echo ">> 1/5 启动依赖 (RocketMQ + Redis)"
$DC down -v >/dev/null 2>&1 || true  # 清理上次残留的同名容器,避免 name conflict
$DC up -d

echo ">> 2/5 等待就绪"
wait_port() {
  for _ in $(seq 1 60); do
    if (exec 3<>"/dev/tcp/$1/$2") 2>/dev/null; then exec 3>&- 3<&-; echo "   $3 就绪"; return 0; fi
    sleep 2
  done
  echo "   等待 $3($1:$2)超时" >&2; return 1
}
wait_port 127.0.0.1 6379 Redis
wait_port 127.0.0.1 8080 RocketMQ-proxy
sleep 5

echo ">> 2.5/5 确保 topic (notify-main=DELAY / notify-dlq=NORMAL) 并清空 Redis"
docker exec rmq-broker sh mqadmin deleteTopic -n namesrv:9876 -c DefaultCluster -t notify-main >/dev/null 2>&1 || true
docker exec rmq-broker sh mqadmin updateTopic -n namesrv:9876 -c DefaultCluster -t notify-main -a +message.type=DELAY >/dev/null 2>&1 \
  && echo "   notify-main(DELAY) 就绪" || echo "   notify-main 创建失败" >&2
docker exec rmq-broker sh mqadmin updateTopic -n namesrv:9876 -c DefaultCluster -t notify-dlq >/dev/null 2>&1 \
  && echo "   notify-dlq(NORMAL) 就绪" || echo "   notify-dlq 创建失败" >&2
docker exec notify-redis redis-cli FLUSHALL >/dev/null 2>&1 || true

echo ">> 3/5 启动两个进程:service(:8000) 与 worker"
go build -o /tmp/notify-service ./cmd/service
go build -o /tmp/notify-worker ./cmd/worker

# service 需重试启动:proxy 建 topic 后路由缓存刷新约 30s。
for attempt in $(seq 1 12); do
  /tmp/notify-service -conf "$CONF" >"$SVC_LOG" 2>&1 &
  SVC_PID=$!
  sleep 6
  if kill -0 "$SVC_PID" 2>/dev/null; then echo "   service 就绪 (第 $attempt 次)"; break; fi
  echo "   service 路由未就绪,重试 $attempt/12" >&2; sleep 5
done
kill -0 "${SVC_PID:-}" 2>/dev/null || { echo "   service 启动失败:"; tail -5 "$SVC_LOG"; exit 1; }

/tmp/notify-worker -conf "$CONF" >"$WRK_LOG" 2>&1 &
WRK_PID=$!
sleep 4
kill -0 "$WRK_PID" 2>/dev/null || { echo "   worker 启动失败:"; tail -5 "$WRK_LOG"; exit 1; }
echo "   worker 就绪"

echo ">> 4/5 向 service 触发场景"
submit() { echo "   - $1"; curl -s -o /dev/null -w "     HTTP %{http_code}\n" -XPOST "$BASE/api/v1/notifications" -H 'Content-Type: application/json' -d "$2"; }
submit "成功(2xx)"           '{"biz_id":"b","notification_id":"split-ok","target":{"url":"'"$BASE"'/demo/ok"}}'
submit "抖动后恢复(500x2->200)" '{"biz_id":"b","notification_id":"split-flaky","target":{"url":"'"$BASE"'/demo/flaky?key=split&fail=2"}}'
submit "持续故障->进死信"      '{"biz_id":"b","notification_id":"split-down","max_retries":3,"target":{"url":"'"$BASE"'/demo/down"}}'

echo ">> 等待退避链路完成(约 10s)"
sleep 12

echo ">> 5/5 worker 关键日志(投递发生在独立进程)"
grep -E '\[deliver\] (DELIVER|SUCCESS|RETRY|DLQ|SKIP)' "$WRK_LOG" || true
echo "   ---- service 日志: $SVC_LOG ; worker 日志: $WRK_LOG ----"
echo ">> 完成。CLEANUP=1 重跑可在结束时拆除容器。"
