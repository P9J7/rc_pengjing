// Command standalone 是「内存同进程」版本:受理与投递在一个进程内,用内存队列 /
// 内存去重,零外部依赖,go run 即跑。用于演示与本地开发。
//
// 它直接装配内存实现,不走 internal/app 的生产组装——与生产版(cmd/service +
// cmd/worker)彻底隔离。
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"rc_pengjing/internal/biz"
	"rc_pengjing/internal/conf"
	"rc_pengjing/internal/data/dedup"
	"rc_pengjing/internal/data/queue"
	"rc_pengjing/internal/domain"
	"rc_pengjing/internal/metrics"
	httpsrv "rc_pengjing/internal/transport/http"
)

func main() {
	confPath := flag.String("conf", "configs/config.yaml", "path to config file")
	flag.Parse()

	c, err := conf.Load(*confPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// 直接装配内存实现(无后端开关)。
	q := queue.NewMemory(1024, c.Delivery.Workers)
	dd := dedup.NewMemory(time.Duration(c.Dedup.TTL))
	m := metrics.New()

	biz.NewDeliverer(q, dd, biz.DeliverConfig{
		Backoff:        c.Delivery.BackoffDurations(),
		RequestTimeout: time.Duration(c.Delivery.RequestTimeout),
		Metrics:        m,
	}).Register()
	if err := q.Start(ctx); err != nil {
		log.Fatalf("start queue: %v", err)
	}
	go drainDLQ(ctx, q.DLQ())

	srv := httpsrv.NewServer(c.Server.Addr, biz.NewAcceptor(q, m), c.Server.Demo, m)
	go func() {
		log.Printf("[standalone] listening on %s (in-memory, all-in-one, demo=%v)", c.Server.Addr, c.Server.Demo)
		log.Printf("日志前缀: [accept]受理 [deliver]投递 [vendor]假供应商 [DLQ]死信")
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http server error: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("[standalone] shutting down...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	q.Stop()
	_ = os.Stdout.Sync()
}

func drainDLQ(ctx context.Context, dlq <-chan domain.Message) {
	for {
		select {
		case <-ctx.Done():
			return
		case m := <-dlq:
			log.Printf("[DLQ]     key=%s retries=%d last_error=%q url=%s  <== 需人工介入",
				m.DedupKey(), m.RetryCount, m.LastError, m.URL)
		}
	}
}
