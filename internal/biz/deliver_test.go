package biz

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"rc_pengjing/internal/domain"
)

// fakeQueue 记录 Deliverer 对队列的行为,便于断言退避/死信。
type fakeQueue struct {
	mu        sync.Mutex
	delayed   []domain.Message
	dead      []domain.Message
	handler   domain.Handler
	failSends bool // 为 true 时 PublishDelay/DeadLetter 返回错误,模拟 MQ 发送失败
}

func (q *fakeQueue) Publish(context.Context, domain.Message) error { return nil }
func (q *fakeQueue) PublishDelay(_ context.Context, m domain.Message, _ int64) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.failSends {
		return errSend
	}
	q.delayed = append(q.delayed, m)
	return nil
}
func (q *fakeQueue) DeadLetter(_ context.Context, m domain.Message) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.failSends {
		return errSend
	}
	q.dead = append(q.dead, m)
	return nil
}
func (q *fakeQueue) Subscribe(h domain.Handler) { q.handler = h }

var errSend = fmt.Errorf("send failed")

// fakeDedup 内存去重,并记录 MarkDone 次数。
type fakeDedup struct {
	mu    sync.Mutex
	done  map[string]bool
	marks int32
}

func newFakeDedup() *fakeDedup { return &fakeDedup{done: map[string]bool{}} }
func (d *fakeDedup) Done(_ context.Context, k string) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.done[k], nil
}
func (d *fakeDedup) MarkDone(_ context.Context, k string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.done[k] = true
	atomic.AddInt32(&d.marks, 1)
	return nil
}

func testDeliverer(q domain.Queue, d domain.Dedup) *Deliverer {
	cfg := DeliverConfig{Backoff: []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}, RequestTimeout: 2 * time.Second}
	return NewDeliverer(q, d, cfg)
}

func msg(url string) domain.Message {
	return domain.Message{BizID: "b", NotificationID: "n", URL: url, Method: "POST", MaxRetries: 3}
}

func TestDeliver_2xx_MarksDone(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	q, d := &fakeQueue{}, newFakeDedup()
	w := testDeliverer(q, d)
	if err := w.handle(context.Background(), msg(srv.URL)); err != nil {
		t.Fatal(err)
	}
	if d.marks != 1 {
		t.Fatalf("want 1 mark, got %d", d.marks)
	}
	if len(q.delayed) != 0 || len(q.dead) != 0 {
		t.Fatalf("2xx should not retry or dead-letter")
	}
}

func TestDeliver_4xx_GoesToDLQ_NoRetry(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()

	q, d := &fakeQueue{}, newFakeDedup()
	w := testDeliverer(q, d)
	_ = w.handle(context.Background(), msg(srv.URL))
	if len(q.dead) != 1 {
		t.Fatalf("4xx should dead-letter, got %d", len(q.dead))
	}
	if len(q.delayed) != 0 {
		t.Fatalf("4xx must not retry")
	}
	if d.marks != 0 {
		t.Fatalf("failure must not mark done")
	}
}

func TestDeliver_5xx_Retries(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	q, d := &fakeQueue{}, newFakeDedup()
	w := testDeliverer(q, d)
	_ = w.handle(context.Background(), msg(srv.URL))
	if len(q.delayed) != 1 || q.delayed[0].RetryCount != 1 {
		t.Fatalf("5xx should re-enqueue with retry_count=1, got %+v", q.delayed)
	}
	if d.marks != 0 {
		t.Fatalf("failure must not mark done")
	}
}

func TestRetryExhausted_GoesToDLQ(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	q, d := &fakeQueue{}, newFakeDedup()
	w := testDeliverer(q, d)
	m := msg(srv.URL)
	m.RetryCount = 3 // 已达 MaxRetries
	_ = w.handle(context.Background(), m)
	if len(q.dead) != 1 {
		t.Fatalf("exhausted retries should dead-letter, got %d", len(q.dead))
	}
	if len(q.delayed) != 0 {
		t.Fatalf("exhausted retries must not re-enqueue")
	}
}

func TestDedup_SkipsAlreadyDone(t *testing.T) {
	called := int32(0)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&called, 1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	q, d := &fakeQueue{}, newFakeDedup()
	d.done["b:n"] = true
	w := testDeliverer(q, d)
	_ = w.handle(context.Background(), msg(srv.URL))
	if called != 0 {
		t.Fatalf("already-done message must not hit the vendor")
	}
}

func TestClassify(t *testing.T) {
	cases := []struct {
		code int
		want outcome
	}{
		{200, success}, {204, success},
		{400, nonRetryable}, {404, nonRetryable},
		{408, retryable}, {429, retryable},
		{500, retryable}, {503, retryable},
	}
	for _, c := range cases {
		if got, _ := classify(c.code); got != c.want {
			t.Errorf("classify(%d)=%v want %v", c.code, got, c.want)
		}
	}
}

// 关键回归:退避消息发送失败时,handle 必须返回 error,让上层不 Ack、等 MQ 重投,
// 绝不能吞错(否则原消息被 Ack 而退避消息又没发出去 -> 丢消息)。
func TestDeliver_RetrySendFail_ReturnsError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	q, d := &fakeQueue{failSends: true}, newFakeDedup()
	w := testDeliverer(q, d)
	if err := w.handle(context.Background(), msg(srv.URL)); err == nil {
		t.Fatal("retry re-enqueue failure must return error so message is NOT acked")
	}
	if d.marks != 0 {
		t.Fatal("failed delivery must not mark done")
	}
}

// 关键回归:死信消息发送失败时同理必须返回 error。
func TestDeliver_DeadLetterSendFail_ReturnsError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()

	q, d := &fakeQueue{failSends: true}, newFakeDedup()
	w := testDeliverer(q, d)
	if err := w.handle(context.Background(), msg(srv.URL)); err == nil {
		t.Fatal("dead-letter failure must return error so message is NOT acked")
	}
}
