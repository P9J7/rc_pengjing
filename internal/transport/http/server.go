// Package http 是传输层:gin 路由与 handler,只负责协议(解析、校验、状态码),
// 把业务动作委托给 biz 层。命名的接口路径见 api/openapi.yaml。
package http

import (
	nethttp "net/http"

	"github.com/gin-gonic/gin"

	"rc_pengjing/internal/biz"
	"rc_pengjing/internal/metrics"
)

// NewServer 构造 HTTP Server(gin 引擎 + 路由)。
// enableDemo 为 true 时挂载 /demo/* 假供应商端点,便于验证投递链路。
// m 非 nil 时挂载 /metrics(Prometheus 文本格式)。
func NewServer(addr string, acc *biz.Acceptor, enableDemo bool, m *metrics.Metrics) *nethttp.Server {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())

	r.GET("/healthz", func(c *gin.Context) { c.String(nethttp.StatusOK, "ok") })
	r.POST("/api/v1/notifications", submitHandler(acc))
	if m != nil {
		r.GET("/metrics", gin.WrapF(m.Handler()))
	}
	if enableDemo {
		newVendor().register(r)
	}

	return &nethttp.Server{Addr: addr, Handler: r}
}
