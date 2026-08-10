#!/usr/bin/env bash
# 演示脚本:依次触发 6 种投递场景,配合内存版的日志观察各自处理方式。
#
# 用法:
#   1) 终端 A 启动服务(看日志):   go run ./cmd/standalone
#   2) 终端 B 运行本脚本:          ./scripts/run-standalone-demo.sh
#
# 观察终端 A 的日志前缀:
#   [accept] 受理  [deliver] 投递  [vendor] 假供应商  [DLQ] 死信
set -euo pipefail

BASE="${BASE:-http://localhost:8000}"

submit() { # $1=说明  $2=json
  echo "### $1"
  curl -s -o /dev/null -w "  -> HTTP %{http_code}\n" \
    -XPOST "$BASE/api/v1/notifications" -H 'Content-Type: application/json' -d "$2"
}

# 1. 成功:供应商返回 200,一次投递即成功并写去重标记。
submit "场景1 成功(2xx)" \
  '{"biz_id":"b","notification_id":"ok-1","target":{"url":"'"$BASE"'/demo/ok"}}'

# 2. 不可重试:供应商返回 400,直接进死信,不做无谓重试。
submit "场景2 参数错(4xx 不可重试 -> DLQ)" \
  '{"biz_id":"b","notification_id":"bad-1","target":{"url":"'"$BASE"'/demo/bad"}}'

# 3. 抖动后恢复:前 2 次 500,第 3 次 200。观察退避重试直至成功。
submit "场景3 抖动后恢复(500x2 -> 200,退避重试)" \
  '{"biz_id":"b","notification_id":"flaky-1","target":{"url":"'"$BASE"'/demo/flaky?key=flaky-1&fail=2"}}'

# 4. 持续故障:一直 500,重试耗尽(max_retries=3)后进死信。
submit "场景4 持续故障(重试耗尽 -> DLQ)" \
  '{"biz_id":"b","notification_id":"down-1","max_retries":3,"target":{"url":"'"$BASE"'/demo/down"}}'

# 5. 非法请求:缺 url,受理侧直接 400 拒绝(不入队)。
submit "场景5 非法请求(缺 url -> 400 拒绝)" \
  '{"biz_id":"b","notification_id":"x","target":{}}'

# 6. 去重:重复提交场景1已成功的 notification_id,worker 命中去重标记跳过。
sleep 1
submit "场景6 去重(重复提交 ok-1 -> worker SKIP)" \
  '{"biz_id":"b","notification_id":"ok-1","target":{"url":"'"$BASE"'/demo/ok"}}'

echo
echo "已全部提交。请查看服务端日志观察各场景处理过程(场景3/4 的退避需等待几秒)。"
