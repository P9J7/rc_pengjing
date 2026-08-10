package http

import (
	"errors"
	nethttp "net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"rc_pengjing/internal/biz"
	"rc_pengjing/internal/domain"
)

const defaultMaxRetries = 6

type submitRequest struct {
	BizID          string `json:"biz_id"`
	NotificationID string `json:"notification_id"`
	Target         struct {
		URL     string            `json:"url"`
		Method  string            `json:"method"`
		Headers map[string]string `json:"headers"`
		Body    string            `json:"body"`
	} `json:"target"`
	MaxRetries int `json:"max_retries"`
}

var allowedMethods = map[string]bool{
	nethttp.MethodGet: true, nethttp.MethodPost: true, nethttp.MethodPut: true,
	nethttp.MethodPatch: true, nethttp.MethodDelete: true,
}

// validate 只做系统边界校验:必填项与 url/method 合法性。不理解供应商语义。
func (r *submitRequest) validate() error {
	if strings.TrimSpace(r.BizID) == "" {
		return errors.New("biz_id is required")
	}
	if strings.TrimSpace(r.NotificationID) == "" {
		return errors.New("notification_id is required")
	}
	if strings.TrimSpace(r.Target.URL) == "" {
		return errors.New("target.url is required")
	}
	u, err := url.Parse(r.Target.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return errors.New("target.url must be a valid http/https url")
	}
	if r.Target.Method != "" && !allowedMethods[strings.ToUpper(r.Target.Method)] {
		return errors.New("target.method is not a supported http method")
	}
	return nil
}

// submitHandler 处理 POST /api/v1/notifications:校验 -> 组装 domain.Message -> 交 biz 入队。
func submitHandler(acc *biz.Acceptor) gin.HandlerFunc {
	return func(c *gin.Context) {
		var req submitRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(nethttp.StatusBadRequest, gin.H{"error": "invalid json body"})
			return
		}
		if err := req.validate(); err != nil {
			c.JSON(nethttp.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}

		method := strings.ToUpper(req.Target.Method)
		if method == "" {
			method = nethttp.MethodPost
		}
		maxRetries := req.MaxRetries
		if maxRetries <= 0 {
			maxRetries = defaultMaxRetries
		}

		msg := domain.Message{
			BizID:          req.BizID,
			NotificationID: req.NotificationID,
			URL:            req.Target.URL,
			Method:         method,
			Headers:        req.Target.Headers,
			Body:           req.Target.Body,
			MaxRetries:     maxRetries,
			FirstSeen:      time.Now().UnixMilli(),
		}

		if err := acc.Submit(c.Request.Context(), msg); err != nil {
			c.JSON(nethttp.StatusServiceUnavailable, gin.H{"error": "failed to enqueue notification"})
			return
		}
		c.JSON(nethttp.StatusAccepted, gin.H{
			"accepted":        true,
			"notification_id": req.NotificationID,
		})
	}
}
