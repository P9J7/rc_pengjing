// Command service 是生产拆分部署的「受理侧」:HTTP 接入 + producer-only,
// 通知入队后立即返回 202,不消费、不投递。配合 cmd/worker 使用,共用 RocketMQ。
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

	"rc_pengjing/internal/app"
	"rc_pengjing/internal/biz"
	"rc_pengjing/internal/conf"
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

	backends, err := app.ForService(c)
	if err != nil {
		log.Fatalf("build service backends: %v", err)
	}
	if err := backends.Start(ctx); err != nil {
		log.Fatalf("start producer: %v", err)
	}

	m := metrics.New()
	srv := httpsrv.NewServer(c.Server.Addr, biz.NewAcceptor(backends.Queue, m), c.Server.Demo, m)
	go func() {
		log.Printf("[service] listening on %s (producer-only, demo=%v)", c.Server.Addr, c.Server.Demo)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http server error: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("[service] shutting down...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	backends.Stop()
	_ = os.Stdout.Sync()
}
