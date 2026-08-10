package dedup

import (
	"context"
	"sync"
	"time"
)

// Memory 是 domain.Dedup 的内存实现:一个带 TTL 的完成标记集合。
// 生产环境换成 Redis(SET key 1 EX ttl / EXISTS key)。
type Memory struct {
	ttl time.Duration

	mu      sync.Mutex
	entries map[string]time.Time // key -> 过期时间
}

func NewMemory(ttl time.Duration) *Memory {
	if ttl <= 0 {
		ttl = 7 * 24 * time.Hour
	}
	return &Memory{ttl: ttl, entries: make(map[string]time.Time)}
}

func (d *Memory) Done(_ context.Context, key string) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	exp, ok := d.entries[key]
	if !ok {
		return false, nil
	}
	if time.Now().After(exp) {
		delete(d.entries, key) // 惰性过期
		return false, nil
	}
	return true, nil
}

func (d *Memory) MarkDone(_ context.Context, key string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.entries[key] = time.Now().Add(d.ttl)
	return nil
}
