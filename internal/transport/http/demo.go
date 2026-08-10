package http

import (
	"log"
	nethttp "net/http"
	"strconv"
	"sync"

	"github.com/gin-gonic/gin"
)

// vendor 是一组「假供应商」端点,模拟真实外部 API 的各种行为
// (成功 / 参数错 / 持续故障 / 抖动后恢复),让检查人无需外部依赖即可观察
// 投递系统在各场景下的处理方式。仅用于演示/验证。
type vendor struct {
	mu   sync.Mutex
	seen map[string]int // flaky 端点按 key 记录已收到的请求次数
}

func newVendor() *vendor { return &vendor{seen: map[string]int{}} }

func (v *vendor) register(r gin.IRouter) {
	g := r.Group("/demo")
	g.Any("/ok", v.ok)
	g.Any("/bad", v.bad)
	g.Any("/down", v.down)
	g.Any("/flaky", v.flaky)
}

func (v *vendor) ok(c *gin.Context) {
	log.Printf("[vendor]  /demo/ok      -> 200 (success)")
	c.JSON(nethttp.StatusOK, gin.H{"vendor": "ok"})
}

func (v *vendor) bad(c *gin.Context) {
	log.Printf("[vendor]  /demo/bad     -> 400 (non-retryable)")
	c.JSON(nethttp.StatusBadRequest, gin.H{"vendor": "bad request"})
}

func (v *vendor) down(c *gin.Context) {
	log.Printf("[vendor]  /demo/down    -> 500 (retryable, always down)")
	c.JSON(nethttp.StatusInternalServerError, gin.H{"vendor": "down"})
}

// flaky 前 fail 次返回 500,之后返回 200。用 key 区分不同用例的计数。
// 例:/demo/flaky?key=pay&fail=2
func (v *vendor) flaky(c *gin.Context) {
	key := c.DefaultQuery("key", "default")
	fail, _ := strconv.Atoi(c.DefaultQuery("fail", "2"))

	v.mu.Lock()
	v.seen[key]++
	n := v.seen[key]
	v.mu.Unlock()

	if n <= fail {
		log.Printf("[vendor]  /demo/flaky   -> 500 (attempt %d/%d failing) key=%s", n, fail, key)
		c.JSON(nethttp.StatusInternalServerError, gin.H{"vendor": "temporarily unavailable", "attempt": n})
		return
	}
	log.Printf("[vendor]  /demo/flaky   -> 200 (recovered on attempt %d) key=%s", n, key)
	c.JSON(nethttp.StatusOK, gin.H{"vendor": "recovered", "attempt": n})
}
