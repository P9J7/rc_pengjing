// Package biz 是业务用例层:只表达「做什么」,不关心 HTTP/MQ/Redis 等具体技术。
// 它依赖 domain 的端口接口(Queue/Dedup),由 app 注入具体实现。
package biz

import (
	"context"
	"log"

	"rc_pengjing/internal/domain"
	"rc_pengjing/internal/metrics"
)

// Acceptor 受理用例:把已构造好的通知消息入队,受理后立即返回。
// 不等待投递结果、不落库、不查询。请求校验属于传输层边界,不在此。
type Acceptor struct {
	queue   domain.Queue
	metrics *metrics.Metrics
}

// NewAcceptor 构造受理用例。m 可为 nil(不记录指标)。
func NewAcceptor(q domain.Queue, m *metrics.Metrics) *Acceptor {
	return &Acceptor{queue: q, metrics: m}
}

// Submit 将消息投递到主队列。入队失败必须向上返回,让调用方(业务系统)感知重试,
// 不吞错——否则会静默丢消息。
func (a *Acceptor) Submit(ctx context.Context, m domain.Message) error {
	if err := a.queue.Publish(ctx, m); err != nil {
		log.Printf("[accept]  REJECT   key=%s reason=enqueue-failed err=%v", m.DedupKey(), err)
		return err
	}
	a.metrics.IncAccepted()
	log.Printf("[accept]  ACCEPTED key=%s -> enqueued (max_retries=%d)", m.DedupKey(), m.MaxRetries)
	return nil
}
