// Command worker 是生产拆分部署的「投递侧」:消费 RocketMQ 主 topic,发起 HTTP
// 投递,按结果做退避重投 / 死信,并用 Redis 去重挡重复。配合 cmd/service 使用。
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os/signal"
	"syscall"

	"rc_pengjing/internal/app"
	"rc_pengjing/internal/biz"
	"rc_pengjing/internal/conf"
	"rc_pengjing/internal/metrics"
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

	backends, err := app.ForWorker(c)
	if err != nil {
		log.Fatalf("build worker backends: %v", err)
	}

	m := metrics.New()
	dcfg := app.DeliverConfig(c)
	dcfg.Metrics = m
	biz.NewDeliverer(backends.Queue, backends.Dedup, dcfg).Register()
	if err := backends.Start(ctx); err != nil {
		log.Fatalf("start worker: %v", err)
	}
	log.Printf("[worker] consuming %s (dedup=%s, workers=%d)", c.RocketMQ.TopicMain, c.Dedup.Kind, c.Delivery.Workers)

	// 投递侧无 HTTP 接入,但需独立暴露 /metrics 供采集与告警(DLQ 增长告警见 design.md 3.3)。
	metricsAddr := c.Server.MetricsAddr
	if metricsAddr == "" {
		metricsAddr = ":9090"
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", m.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	metricsSrv := &http.Server{Addr: metricsAddr, Handler: mux}
	go func() {
		log.Printf("[worker] metrics on %s/metrics", metricsAddr)
		if err := metricsSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("[worker] metrics server error: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("[worker] shutting down...")
	_ = metricsSrv.Close()
	backends.Stop()
}
