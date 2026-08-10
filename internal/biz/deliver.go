package biz

import (
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"rc_pengjing/internal/domain"
	"rc_pengjing/internal/metrics"
)

// DeliverConfig 投递用例配置。
type DeliverConfig struct {
	// Backoff 退避档,索引 = 已重试次数-1;用尽后进死信。
	Backoff []time.Duration
	// RequestTimeout 单次 HTTP 请求超时。
	RequestTimeout time.Duration
	// Metrics 可观测性出口;可为 nil(不记录)。
	Metrics *metrics.Metrics
}

// Deliverer 投递用例:消费消息 -> 去重 -> 发 HTTP -> 判定 -> 成功/退避/死信。
type Deliverer struct {
	queue   domain.Queue
	dedup   domain.Dedup
	client  *http.Client
	cfg     DeliverConfig
	metrics *metrics.Metrics
}

func NewDeliverer(q domain.Queue, d domain.Dedup, cfg DeliverConfig) *Deliverer {
	return &Deliverer{
		queue:   q,
		dedup:   d,
		client:  &http.Client{Timeout: cfg.RequestTimeout},
		cfg:     cfg,
		metrics: cfg.Metrics,
	}
}

// Register 把投递逻辑注册为队列消费者。
func (d *Deliverer) Register() { d.queue.Subscribe(d.handle) }

// outcome 投递结果分类。
type outcome int

const (
	success outcome = iota
	retryable
	nonRetryable
)

func (d *Deliverer) handle(ctx context.Context, m domain.Message) error {
	key := m.DedupKey()
	attempt := m.RetryCount + 1

	// 1. 去重:挡住重试链路里的重复投递(尽力,非强保证)。
	done, err := d.dedup.Done(ctx, key)
	if err != nil {
		// 去重存储异常时,宁可重复也不丢:继续投递。
		log.Printf("[deliver] dedup check failed key=%s err=%v (continue)", key, err)
	} else if done {
		log.Printf("[deliver] SKIP     key=%s reason=already-delivered (dedup hit)", key)
		return nil
	}

	// 2. 发起 HTTP 投递。
	log.Printf("[deliver] DELIVER  key=%s attempt=%d/%d %s %s", key, attempt, m.MaxRetries+1, m.Method, m.URL)
	oc, reason := d.deliver(ctx, m)

	switch oc {
	case success:
		// 3a. 成功后才写完成标记(失败不写,避免误跳过导致丢消息)。
		if err := d.dedup.MarkDone(ctx, key); err != nil {
			log.Printf("[deliver] mark done failed key=%s err=%v", key, err)
		}
		d.metrics.IncDeliverSuccess()
		log.Printf("[deliver] SUCCESS  key=%s attempt=%d -> mark done (dedup written)", key, attempt)
		return nil

	case nonRetryable:
		// 3b. 明确不可重试(4xx 参数错等)-> 直接死信。
		m.LastError = reason
		log.Printf("[deliver] DLQ      key=%s reason=non-retryable(%s) age=%s -> dead-letter, no retry",
			key, reason, age(m))
		if err := d.queue.DeadLetter(ctx, m); err != nil {
			// 死信消息未能发出:不能当作已处理,交由上层不 Ack、等待 MQ 重投。
			d.metrics.IncInflightError()
			return err
		}
		d.metrics.IncDeliverDLQ()
		return nil

	default: // retryable
		// 3c. 瞬时失败 -> 退避重投;次数耗尽 -> 死信。
		if m.RetryCount >= m.MaxRetries || m.RetryCount >= len(d.cfg.Backoff) {
			m.LastError = reason
			log.Printf("[deliver] DLQ      key=%s reason=retries-exhausted(%s) attempts=%d age=%s -> dead-letter",
				key, reason, attempt, age(m))
			if err := d.queue.DeadLetter(ctx, m); err != nil {
				d.metrics.IncInflightError()
				return err
			}
			d.metrics.IncDeliverDLQ()
			return nil
		}
		delay := d.cfg.Backoff[m.RetryCount]
		m.RetryCount++
		m.LastError = reason
		log.Printf("[deliver] RETRY    key=%s reason=retryable(%s) -> re-enqueue in %s (next attempt %d/%d)",
			key, reason, delay, m.RetryCount+1, m.MaxRetries+1)
		if err := d.queue.PublishDelay(ctx, m, delay.Milliseconds()); err != nil {
			// 退避消息未能发出:同理不能丢,返回 error 让上层不 Ack、等 MQ 重投。
			d.metrics.IncInflightError()
			return err
		}
		d.metrics.IncDeliverRetry()
		return nil
	}
}

// age 返回消息自首次受理以来的耗时,便于观察长期重试消息在系统内的滞留时长。
func age(m domain.Message) time.Duration {
	if m.FirstSeen <= 0 {
		return 0
	}
	return time.Since(time.UnixMilli(m.FirstSeen)).Truncate(time.Millisecond)
}

// deliver 发起一次 HTTP 请求并把结果归类。
func (d *Deliverer) deliver(ctx context.Context, m domain.Message) (outcome, string) {
	var bodyReader io.Reader
	if m.Body != "" {
		bodyReader = strings.NewReader(m.Body)
	}
	req, err := http.NewRequestWithContext(ctx, m.Method, m.URL, bodyReader)
	if err != nil {
		// 构造失败属于请求本身有问题,不可重试。
		return nonRetryable, fmt.Sprintf("build request: %v", err)
	}
	for k, v := range m.Headers {
		// Host 是特殊 header:必须写 req.Host,用 Header.Set 不会生效。
		// 部分供应商(网关/多租户路由)依赖 Host 分发,故显式透传。
		if strings.EqualFold(k, "Host") {
			req.Host = v
			continue
		}
		req.Header.Set(k, v)
	}

	start := time.Now()
	resp, err := d.client.Do(req)
	d.metrics.ObserveDeliverMs(time.Since(start).Milliseconds())
	if err != nil {
		// 连接失败 / 超时 / IO -> 可重试。
		return retryable, fmt.Sprintf("transport error: %v", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body) // 读净以复用连接
		_ = resp.Body.Close()
	}()

	return classify(resp.StatusCode)
}

// classify 按状态码归类。业务方不关心返回值,故只看状态码。
func classify(code int) (outcome, string) {
	switch {
	case code >= 200 && code < 300:
		return success, ""
	case code == http.StatusRequestTimeout || code == http.StatusTooManyRequests:
		// 408 / 429 视为瞬时,可重试。
		return retryable, fmt.Sprintf("status %d", code)
	case code >= 400 && code < 500:
		// 其余 4xx 是请求本身问题,重试无意义。
		return nonRetryable, fmt.Sprintf("status %d", code)
	default:
		// 5xx 及其它 -> 可重试。
		return retryable, fmt.Sprintf("status %d", code)
	}
}
