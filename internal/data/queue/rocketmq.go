package queue

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	rmq "github.com/apache/rocketmq-clients/golang/v5"
	"github.com/apache/rocketmq-clients/golang/v5/credentials"

	"rc_pengjing/internal/domain"
)

// RocketMQ 是 domain.Queue 的生产实现,基于 RocketMQ 5.x 的 gRPC 客户端
// (rocketmq-clients/golang),连接 proxy 端点(默认 :8080)。
//
// 生产语义映射:
//   - Publish        -> 发送到主 topic
//   - PublishDelay   -> SetDelayTimestamp 定时消息(任意延迟,退避曲线可控)
//   - DeadLetter     -> 发送到独立死信 topic
//   - Subscribe/Start-> SimpleConsumer 拉取 + 手动 Ack;接收与处理解耦,处理池并发
//     消费、有界背压(见 Start),消费者组多实例天然协调
//
// 与内存实现保持同一套上层语义:worker 始终「处理完就 Ack」,重试通过重新发送
// 延迟消息实现,不依赖 MQ 自带消费重试。
type RocketMQ struct {
	producer  rmq.Producer
	consumer  rmq.SimpleConsumer
	topicMain string
	topicDLQ  string
	workers   int
	await     time.Duration
	invisible time.Duration

	mu              sync.Mutex
	handler         domain.Handler
	consumerStarted bool
	wg              sync.WaitGroup
}

// RocketMQConfig 连接与主题配置。
type RocketMQConfig struct {
	Endpoint       string // proxy 端点,如 127.0.0.1:8080
	AccessKey      string // 无 ACL 时留空,内部用占位符满足校验
	SecretKey      string
	ConsumerGroup  string
	TopicMain      string
	TopicDLQ       string
	Workers        int
	RequestTimeout time.Duration // 单次 HTTP 投递超时,用于派生消费不可见时长,防重复投递
}

func NewRocketMQ(cfg RocketMQConfig) (*RocketMQ, error) {
	if cfg.Workers <= 0 {
		cfg.Workers = 4
	}
	ak, sk := cfg.AccessKey, cfg.SecretKey
	if ak == "" {
		ak = "rocketmq" // 本地无 ACL 时占位,满足客户端 required 校验
	}
	if sk == "" {
		sk = "rocketmq"
	}
	conf := &rmq.Config{
		Endpoint:      cfg.Endpoint,
		ConsumerGroup: cfg.ConsumerGroup,
		Credentials:   &credentials.SessionCredentials{AccessKey: ak, AccessSecret: sk},
	}

	producer, err := rmq.NewProducer(conf, rmq.WithTopics(cfg.TopicMain, cfg.TopicDLQ))
	if err != nil {
		return nil, fmt.Errorf("new producer: %w", err)
	}
	consumer, err := rmq.NewSimpleConsumer(conf,
		rmq.WithSimpleAwaitDuration(5*time.Second),
		rmq.WithSimpleSubscriptionExpressions(map[string]*rmq.FilterExpression{
			cfg.TopicMain: rmq.SUB_ALL,
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("new consumer: %w", err)
	}

	return &RocketMQ{
		producer:  producer,
		consumer:  consumer,
		topicMain: cfg.TopicMain,
		topicDLQ:  cfg.TopicDLQ,
		workers:   cfg.Workers,
		await:     5 * time.Second,
		invisible: invisibleFor(cfg.RequestTimeout),
	}, nil
}

// invisibleFor 由单次投递超时派生消费不可见时长(invisible time)。
//
// 消息在被 Receive 后 invisible 时长内对其它消费者不可见;若单条处理(去重查询 +
// HTTP 投递,上界≈request_timeout)耗时超过 invisible,MQ 会把它重新投递给另一个
// 消费者并发处理,造成**超出稳态并发之外的额外重复**。因此必须保证
// invisible 明显大于 request_timeout。取 request_timeout 的 3 倍并设 30s 下限,
// 留出去重往返与网络抖动的余量。这是把「重复只在 rebalance 窗口发生」这一声明
// 真正落到配置约束上,而非口头假设。
func invisibleFor(requestTimeout time.Duration) time.Duration {
	const floor = 30 * time.Second
	inv := requestTimeout * 3
	if inv < floor {
		inv = floor
	}
	return inv
}

func (q *RocketMQ) send(ctx context.Context, topic string, m domain.Message, deliverAt time.Time) error {
	body, err := m.Encode()
	if err != nil {
		return err
	}
	msg := &rmq.Message{Topic: topic, Body: body}
	msg.SetKeys(m.DedupKey())
	if !deliverAt.IsZero() {
		msg.SetDelayTimestamp(deliverAt)
	}
	_, err = q.producer.Send(ctx, msg)
	return err
}

// Publish 立即投递到主 topic。
//
// 注意:主 topic 在 RocketMQ 5.x 中须为 DELAY 类型(因为重试用延迟消息)。
// 一个 topic 只接受单一消息类型,故「立即投递」也走延迟消息、投递时间戳设为当前,
// 使普通投递与退避重投共用同一 topic,不触发「message type not match」。
func (q *RocketMQ) Publish(ctx context.Context, m domain.Message) error {
	return q.send(ctx, q.topicMain, m, time.Now())
}

func (q *RocketMQ) PublishDelay(ctx context.Context, m domain.Message, delayMs int64) error {
	return q.send(ctx, q.topicMain, m, time.Now().Add(time.Duration(delayMs)*time.Millisecond))
}

// DeadLetter 普通投递到死信 topic(NORMAL 类型)。
func (q *RocketMQ) DeadLetter(ctx context.Context, m domain.Message) error {
	return q.send(ctx, q.topicDLQ, m, time.Time{})
}

func (q *RocketMQ) Subscribe(h domain.Handler) {
	q.mu.Lock()
	q.handler = h
	q.mu.Unlock()
}

// maxRecvBatch 单次 Receive 的最大拉取条数。批量拉取摊薄网络往返,但实际拉取量
// 受在途并发额度(见 Start 的 slots)约束,不会超过空闲处理能力。
const maxRecvBatch = 16

// Start 启动生产者、消费者并拉起消费。用于 worker 角色。
//
// 消费模型(RocketMQ 官方 SimpleConsumer 推荐范式):接收与处理解耦——
//   - 1 个接收 goroutine 只负责 Receive,并按「空闲处理额度」决定这批拉多少;
//   - workers 个处理 goroutine 从 jobs 并发处理,各自处理完逐条 Ack。
//
// 为什么这么做:invisible(不可见时长)从 Receive 那刻起对整批同时计时。若在
// 同一 goroutine 里串行处理一批,批次尾部的消息要等前面跑完才轮到,极易超过
// invisible 被 MQ 提前重投(重复 + Ack 失效)。改为「收到即并发派发」,让整批
// 几乎同时开始处理,使 invisible 只需覆盖单条处理上界(见 invisibleFor)。
//
// 背压:slots 是容量=workers 的令牌桶,代表在途(已收未处理完)消息额度。接收侧
// 先拿令牌再拉取、拉不满则归还多余令牌;处理侧处理完归还令牌。由此保证在途消息数
// ≤ workers——既不会把慢供应商的并发放大到无界,也不会让消息在内存里空耗 invisible。
func (q *RocketMQ) Start(ctx context.Context) error {
	q.mu.Lock()
	h := q.handler
	q.mu.Unlock()
	if h == nil {
		return fmt.Errorf("rocketmq: Start called before Subscribe")
	}
	if err := q.producer.Start(); err != nil {
		return fmt.Errorf("start producer: %w", err)
	}
	if err := q.consumer.Start(); err != nil {
		return fmt.Errorf("start consumer: %w", err)
	}
	q.consumerStarted = true

	slots := make(chan struct{}, q.workers)
	for i := 0; i < q.workers; i++ {
		slots <- struct{}{} // 预填满额度
	}
	jobs := make(chan *rmq.MessageView, q.workers)

	// 处理池:并发处理,处理完归还令牌。
	for i := 0; i < q.workers; i++ {
		q.wg.Add(1)
		go func() {
			defer q.wg.Done()
			for v := range jobs {
				q.process(ctx, h, v)
				slots <- struct{}{}
			}
		}()
	}

	// 接收循环:ctx 结束后关闭 jobs,处理池排空后自然退出。
	q.wg.Add(1)
	go func() {
		defer q.wg.Done()
		defer close(jobs)
		q.receiveLoop(ctx, slots, jobs)
	}()
	return nil
}

// StartProducerOnly 只启动生产者,不消费。用于 service 角色(仅入队,不投递)。
func (q *RocketMQ) StartProducerOnly(context.Context) error {
	if err := q.producer.Start(); err != nil {
		return fmt.Errorf("start producer: %w", err)
	}
	return nil
}

// receiveLoop 按空闲额度拉取消息并派发给处理池。
func (q *RocketMQ) receiveLoop(ctx context.Context, slots chan struct{}, jobs chan<- *rmq.MessageView) {
	for {
		// 至少拿到 1 个令牌才拉取(阻塞,避免忙轮询);无空闲额度就等待处理侧归还。
		select {
		case <-ctx.Done():
			return
		case <-slots:
		}
		// 贪心地再拿尽可能多的空闲令牌,一次批量拉取,但不超过 maxRecvBatch。
		n := int32(1)
	grab:
		for n < maxRecvBatch {
			select {
			case <-slots:
				n++
			default:
				break grab
			}
		}

		views, err := q.consumer.Receive(ctx, n, q.invisible)
		if err != nil {
			// 无消息(长轮询超时)属正常;其它错误退避重试。两种情况都先归还全部令牌。
			for i := int32(0); i < n; i++ {
				slots <- struct{}{}
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
			continue
		}
		// 实际收到往往少于 n:把多申请的令牌归还,只为真正收到的消息占用额度。
		for i := len(views); i < int(n); i++ {
			slots <- struct{}{}
		}
		for _, v := range views {
			select {
			case <-ctx.Done():
				// 停机:未派发的消息不 Ack,归还令牌,交由 invisible 超时重投。
				slots <- struct{}{}
			case jobs <- v:
			}
		}
	}
}

// process 处理单条消息:解码 -> handler -> 按结果 Ack / 不 Ack。
func (q *RocketMQ) process(ctx context.Context, h domain.Handler, v *rmq.MessageView) {
	m, derr := domain.Decode(v.GetBody())
	if derr != nil {
		log.Printf("[rocketmq] decode failed msgId=%s err=%v (ack & drop)", v.GetMessageId(), derr)
		_ = q.consumer.Ack(ctx, v)
		return
	}
	if herr := h(ctx, m); herr != nil {
		// handler 只在「重投/死信消息未能成功发出」时返回 error。此时绝不能 Ack——
		// 否则原消息被确认消费、而续命消息又没发出去,这条通知就永久丢失,直接
		// 违背 at-least-once。不 Ack,等 invisible 超时后由 MQ 重新投递整条消息。
		log.Printf("[rocketmq] handler error key=%s err=%v (NOT ack, wait redelivery)", m.DedupKey(), herr)
		return
	}
	// 仅在 handler 成功(已投递/已去重跳过/已成功转投退避或死信)后才 Ack。
	if aerr := q.consumer.Ack(ctx, v); aerr != nil {
		log.Printf("[rocketmq] ack failed key=%s err=%v", m.DedupKey(), aerr)
	}
}

// Stop 优雅停止:等待消费 goroutine 退出并关闭客户端。
func (q *RocketMQ) Stop() {
	q.wg.Wait()
	if q.consumerStarted {
		_ = q.consumer.GracefulStop()
	}
	_ = q.producer.GracefulStop()
}
