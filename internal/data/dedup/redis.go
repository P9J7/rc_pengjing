package dedup

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

// Redis 是 domain.Dedup 的生产实现:用 Redis 的 SET NX EX / EXISTS 存完成标记。
//
// 与内存实现语义一致——仅在投递成功后由 worker 调用 MarkDone。
type Redis struct {
	cli *redis.Client
	ttl time.Duration
}

// NewRedis 建立连接。keyPrefix 统一加在 key 前,便于隔离。
func NewRedis(addr, password string, db int, ttl time.Duration) *Redis {
	if ttl <= 0 {
		ttl = 7 * 24 * time.Hour
	}
	return &Redis{
		cli: redis.NewClient(&redis.Options{Addr: addr, Password: password, DB: db}),
		ttl: ttl,
	}
}

func key(k string) string { return "done:" + k }

func (r *Redis) Done(ctx context.Context, k string) (bool, error) {
	n, err := r.cli.Exists(ctx, key(k)).Result()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

func (r *Redis) MarkDone(ctx context.Context, k string) error {
	return r.cli.Set(ctx, key(k), "1", r.ttl).Err()
}

// Ping 用于启动时健康检查。
func (r *Redis) Ping(ctx context.Context) error { return r.cli.Ping(ctx).Err() }

// Close 释放连接。
func (r *Redis) Close() error { return r.cli.Close() }
