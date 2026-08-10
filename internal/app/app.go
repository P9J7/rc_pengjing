// Package app 是生产(拆分部署)版本的组装根:按 conf 选择 RocketMQ + Redis 后端,
// 把 biz 用例与 data 适配器通过 domain 接口缝拼装起来。
//
// 内存版(cmd/standalone)不经过这里——它直接装配内存实现,保持零配置。
package app

import (
	"context"
	"time"

	"rc_pengjing/internal/biz"
	"rc_pengjing/internal/conf"
	"rc_pengjing/internal/data/dedup"
	"rc_pengjing/internal/data/queue"
	"rc_pengjing/internal/domain"
)

// Backends 是装配结果,统一暴露生命周期。
type Backends struct {
	Queue domain.Queue
	Dedup domain.Dedup

	start func(context.Context) error
	stop  func()
}

func (b *Backends) Start(ctx context.Context) error { return b.start(ctx) }
func (b *Backends) Stop()                           { b.stop() }

// ForService 装配「受理侧」:仅生产(入队),不消费、不去重。
func ForService(c *conf.Config) (*Backends, error) {
	rq, err := newRocketMQ(c)
	if err != nil {
		return nil, err
	}
	return &Backends{Queue: rq, start: rq.StartProducerOnly, stop: rq.Stop}, nil
}

// ForWorker 装配「投递侧」:消费 + 去重(失败时还需生产延迟/死信消息)。
func ForWorker(c *conf.Config) (*Backends, error) {
	d, err := buildDedup(c)
	if err != nil {
		return nil, err
	}
	rq, err := newRocketMQ(c)
	if err != nil {
		return nil, err
	}
	return &Backends{Queue: rq, Dedup: d, start: rq.Start, stop: rq.Stop}, nil
}

// DeliverConfig 从 conf 构造投递用例配置。
func DeliverConfig(c *conf.Config) biz.DeliverConfig {
	return biz.DeliverConfig{
		Backoff:        c.Delivery.BackoffDurations(),
		RequestTimeout: time.Duration(c.Delivery.RequestTimeout),
	}
}

func buildDedup(c *conf.Config) (domain.Dedup, error) {
	ttl := time.Duration(c.Dedup.TTL)
	if c.Dedup.Kind == "memory" {
		return dedup.NewMemory(ttl), nil
	}
	r := dedup.NewRedis(c.Redis.Addr, c.Redis.Password, c.Redis.DB, ttl)
	if err := r.Ping(context.Background()); err != nil {
		return nil, err
	}
	return r, nil
}

func newRocketMQ(c *conf.Config) (*queue.RocketMQ, error) {
	return queue.NewRocketMQ(queue.RocketMQConfig{
		Endpoint:       c.RocketMQ.Endpoint,
		ConsumerGroup:  c.RocketMQ.ConsumerGroup,
		TopicMain:      c.RocketMQ.TopicMain,
		TopicDLQ:       c.RocketMQ.TopicDLQ,
		Workers:        c.Delivery.Workers,
		RequestTimeout: time.Duration(c.Delivery.RequestTimeout),
	})
}
