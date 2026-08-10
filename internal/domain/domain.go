package domain

import (
	"context"
	"encoding/json"
)

// Message 是投递系统内部流转的消息：业务方提交的「一个完整外部 HTTP 请求」
// 加上重试所需的元数据。它既是入队载荷，也是死信载荷。
type Message struct {
	BizID          string            `json:"biz_id"`
	NotificationID string            `json:"notification_id"`
	URL            string            `json:"url"`
	Method         string            `json:"method"`
	Headers        map[string]string `json:"headers"`
	Body           string            `json:"body"`

	RetryCount int   `json:"retry_count"`
	MaxRetries int   `json:"max_retries"`
	FirstSeen  int64 `json:"first_seen_unix_ms"`

	// LastError 仅在进入死信时填充，便于人工排查。
	LastError string `json:"last_error,omitempty"`
}

// DedupKey 是去重/幂等键：业务方 id + 通知唯一 id。
func (m Message) DedupKey() string { return m.BizID + ":" + m.NotificationID }

// Encode 序列化为消息中间件的载荷(JSON)。
func (m Message) Encode() ([]byte, error) { return json.Marshal(m) }

// Decode 从中间件载荷反序列化。
func Decode(b []byte) (Message, error) {
	var m Message
	err := json.Unmarshal(b, &m)
	return m, err
}

// Handler 消费一条消息。返回 error 时由 Queue 决定是否需要外部感知；
// 本系统 worker 内部自行处理重试/死信，正常返回 nil 即视为已消费(ack)。
type Handler func(ctx context.Context, m Message) error

// Queue 是投递系统与消息中间件之间的接口缝。
//
// MVP 用内存实现；生产环境在此处换成 RocketMQ 适配器即可，
// service(生产侧)与 worker(消费侧)的其余代码无需改动。
type Queue interface {
	// Publish 立即投递一条消息到主队列。
	Publish(ctx context.Context, m Message) error
	// PublishDelay 延迟 delayMs 毫秒后再投递到主队列，用于退避重试。
	PublishDelay(ctx context.Context, m Message, delayMs int64) error
	// DeadLetter 把无法投递的消息投入死信，留痕待人工处理。
	DeadLetter(ctx context.Context, m Message) error
	// Subscribe 注册主队列消费者。Queue 负责在多消费者间协调分发(内存实现为单进程)。
	Subscribe(h Handler)
}

// Dedup 是「完成标记」存储的接口缝。MVP 用内存实现；生产换 Redis。
type Dedup interface {
	// Done 判断该 key 是否已被标记为投递完成。
	Done(ctx context.Context, key string) (bool, error)
	// MarkDone 标记该 key 投递完成(带过期)。仅在投递成功后调用。
	MarkDone(ctx context.Context, key string) error
}
