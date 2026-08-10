// Package conf 定义应用配置结构并从 YAML 文件加载。
//
// 配置只在最外层(cmd)读取一次,再传给 app 装配层;业务代码不感知配置来源。
package conf

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

// Config 是应用的完整配置。不同入口按需取用其中的字段:
//   - standalone:Server / Delivery(内存后端,无需 RocketMQ/Redis)
//   - service:   Server / RocketMQ
//   - worker:    Delivery / Dedup / RocketMQ / Redis
type Config struct {
	Server   Server   `yaml:"server"`
	Delivery Delivery `yaml:"delivery"`
	Dedup    Dedup    `yaml:"dedup"`
	RocketMQ RocketMQ `yaml:"rocketmq"`
	Redis    Redis    `yaml:"redis"`
}

type Server struct {
	Addr        string `yaml:"addr"`
	Demo        bool   `yaml:"demo"`         // 是否挂载 /demo/* 假供应商端点(便于验证)
	MetricsAddr string `yaml:"metrics_addr"` // worker 侧 /metrics 监听地址(service/standalone 复用 addr)
}

type Delivery struct {
	Workers        int        `yaml:"workers"`
	RequestTimeout Duration   `yaml:"request_timeout"`
	Backoff        []Duration `yaml:"backoff"` // 退避档,索引=已重试次数-1;用尽进死信
}

type Dedup struct {
	Kind string   `yaml:"kind"` // "redis" | "memory"
	TTL  Duration `yaml:"ttl"`
}

type RocketMQ struct {
	Endpoint      string `yaml:"endpoint"`
	ConsumerGroup string `yaml:"consumer_group"`
	TopicMain     string `yaml:"topic_main"`
	TopicDLQ      string `yaml:"topic_dlq"`
}

type Redis struct {
	Addr     string `yaml:"addr"`
	Password string `yaml:"password"`
	DB       int    `yaml:"db"`
}

// Load 从指定路径读取并解析 YAML 配置。
func Load(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}
	var c Config
	if err := yaml.Unmarshal(b, &c); err != nil {
		return nil, fmt.Errorf("parse config %s: %w", path, err)
	}
	return &c, nil
}

// BackoffDurations 把配置中的退避档转成 []time.Duration。
func (d Delivery) BackoffDurations() []time.Duration {
	out := make([]time.Duration, len(d.Backoff))
	for i, v := range d.Backoff {
		out[i] = time.Duration(v)
	}
	return out
}

// Duration 让 YAML 里的 "10s" / "168h" 直接解析为 time.Duration。
type Duration time.Duration

func (d *Duration) UnmarshalYAML(value *yaml.Node) error {
	dur, err := time.ParseDuration(value.Value)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", value.Value, err)
	}
	*d = Duration(dur)
	return nil
}
