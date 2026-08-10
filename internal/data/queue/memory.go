package queue

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"rc_pengjing/internal/domain"
)

// Memory 是 domain.Queue 的内存实现，供 MVP 单进程零依赖运行。
//
// 生产语义映射:
//   - main   channel  ≈ RocketMQ 主 topic
//   - dlq    channel  ≈ RocketMQ 死信 topic
//   - PublishDelay     ≈ RocketMQ 定时(延迟)消息
//   - Subscribe 起 N 个 goroutine ≈ consumer group 的多消费者
//
// 局限(已在文档声明):消息只存在于进程内存,进程重启即丢失。
// 生产环境换成 RocketMQ 适配器即可获得持久化与跨进程协调。
type Memory struct {
	main    chan domain.Message
	dlq     chan domain.Message
	workers int

	mu      sync.Mutex
	handler domain.Handler
	closed  bool
	wg      sync.WaitGroup
}

func NewMemory(buffer, workers int) *Memory {
	if buffer <= 0 {
		buffer = 1024
	}
	if workers <= 0 {
		workers = 4
	}
	return &Memory{
		main:    make(chan domain.Message, buffer),
		dlq:     make(chan domain.Message, buffer),
		workers: workers,
	}
}

func (q *Memory) Publish(ctx context.Context, m domain.Message) error {
	select {
	case q.main <- m:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (q *Memory) PublishDelay(ctx context.Context, m domain.Message, delayMs int64) error {
	// 用定时器模拟延迟消息:到点后再投主队列。定时器不占用消费 goroutine。
	q.wg.Add(1)
	time.AfterFunc(time.Duration(delayMs)*time.Millisecond, func() {
		defer q.wg.Done()
		q.mu.Lock()
		closed := q.closed
		q.mu.Unlock()
		if closed {
			return
		}
		// 用后台 ctx:此时原请求 ctx 早已返回。
		if err := q.Publish(context.Background(), m); err != nil {
			log.Printf("[queue] re-publish delayed message failed key=%s err=%v", m.DedupKey(), err)
		}
	})
	return nil
}

func (q *Memory) DeadLetter(ctx context.Context, m domain.Message) error {
	select {
	case q.dlq <- m:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (q *Memory) Subscribe(h domain.Handler) {
	q.mu.Lock()
	q.handler = h
	q.mu.Unlock()
}

// Start 启动消费 goroutine(消费者组)。调用前需已 Subscribe。
func (q *Memory) Start(ctx context.Context) error {
	q.mu.Lock()
	h := q.handler
	q.mu.Unlock()
	if h == nil {
		return fmt.Errorf("queue: Start called before Subscribe")
	}
	for i := 0; i < q.workers; i++ {
		q.wg.Add(1)
		go func() {
			defer q.wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case m := <-q.main:
					// worker 内部自行处理重试/死信;此处仅记录异常。
					if err := h(ctx, m); err != nil {
						log.Printf("[queue] handler error key=%s err=%v", m.DedupKey(), err)
					}
				}
			}
		}()
	}
	return nil
}

// Stop 停止接收新消息并等待在途延迟定时器结束。
func (q *Memory) Stop() {
	q.mu.Lock()
	q.closed = true
	q.mu.Unlock()
	q.wg.Wait()
}

// DLQ 暴露死信通道，便于演示/人工消费查看。
func (q *Memory) DLQ() <-chan domain.Message { return q.dlq }
