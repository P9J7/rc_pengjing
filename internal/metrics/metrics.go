// Package metrics 是系统的可观测性出口:用无外部依赖的原子计数器记录受理/投递的
// 关键指标,并以 Prometheus 文本格式通过 /metrics 暴露,供采集与告警。
//
// 设计取舍:MVP 不引入 prometheus client 依赖,手写文本格式即可覆盖「成功率、
// 投递延迟、重试、DLQ 增长、在途失败」这几个可靠性系统的必备信号(见 design.md 3.3)。
// 所有方法对 nil receiver 安全,便于在不需要指标的路径(如单测)传 nil。
package metrics

import (
	"fmt"
	"net/http"
	"sync/atomic"
)

// Metrics 汇总受理与投递侧的核心计数。字段全部为累计量(counter)。
type Metrics struct {
	accepted       atomic.Int64 // 受理成功入队的通知数
	deliverSuccess atomic.Int64 // 投递成功(2xx)数
	deliverRetry   atomic.Int64 // 触发退避重投的次数
	deliverDLQ     atomic.Int64 // 进入死信的数量
	inflightError  atomic.Int64 // 重投/死信消息发送失败、未 Ack、待 MQ 重投的次数
	durationMsSum  atomic.Int64 // 投递请求耗时累计(毫秒)
	durationCount  atomic.Int64 // 投递请求计数(用于算平均延迟)
}

func New() *Metrics { return &Metrics{} }

func (m *Metrics) IncAccepted() {
	if m != nil {
		m.accepted.Add(1)
	}
}

func (m *Metrics) IncDeliverSuccess() {
	if m != nil {
		m.deliverSuccess.Add(1)
	}
}

func (m *Metrics) IncDeliverRetry() {
	if m != nil {
		m.deliverRetry.Add(1)
	}
}

func (m *Metrics) IncDeliverDLQ() {
	if m != nil {
		m.deliverDLQ.Add(1)
	}
}

func (m *Metrics) IncInflightError() {
	if m != nil {
		m.inflightError.Add(1)
	}
}

// ObserveDeliverMs 记录一次 HTTP 投递请求的耗时(毫秒)。
func (m *Metrics) ObserveDeliverMs(ms int64) {
	if m != nil {
		m.durationMsSum.Add(ms)
		m.durationCount.Add(1)
	}
}

// Handler 以 Prometheus 文本格式暴露指标。
func (m *Metrics) Handler() http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		writeCounter(w, "notify_accepted_total", "受理成功入队的通知数", m.accepted.Load())
		writeCounter(w, "notify_deliver_success_total", "投递成功(2xx)数", m.deliverSuccess.Load())
		writeCounter(w, "notify_deliver_retry_total", "触发退避重投的次数", m.deliverRetry.Load())
		writeCounter(w, "notify_deliver_dlq_total", "进入死信的数量", m.deliverDLQ.Load())
		writeCounter(w, "notify_deliver_inflight_error_total", "重投/死信发送失败未 Ack、待重投的次数", m.inflightError.Load())
		writeCounter(w, "notify_deliver_duration_ms_sum", "投递请求耗时累计(毫秒)", m.durationMsSum.Load())
		writeCounter(w, "notify_deliver_duration_ms_count", "投递请求计数", m.durationCount.Load())
	}
}

func writeCounter(w http.ResponseWriter, name, help string, v int64) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", name, help, name, name, v)
}
