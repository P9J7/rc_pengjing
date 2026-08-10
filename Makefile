# 常用操作入口。运行 `make help` 查看全部目标。
.DEFAULT_GOAL := help
CONF ?= configs/config.yaml

.PHONY: help run demo service worker deps deps-down verify test build fmt vet tidy

help: ## 显示帮助
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

run: ## 启动内存版(零依赖,单进程)
	go run ./cmd/standalone -conf $(CONF)

demo: ## 触发 6 种场景(需先另开终端 make run)
	./scripts/run-standalone-demo.sh

deps: ## 起 RocketMQ + Redis 依赖(docker)
	docker compose -f deploy/docker-compose.yml up -d

deps-down: ## 拆除依赖容器
	docker compose -f deploy/docker-compose.yml down -v

service: ## 启动生产·受理侧(需先 make deps)
	go run ./cmd/service -conf $(CONF)

worker: ## 启动生产·投递侧(需先 make deps)
	go run ./cmd/worker -conf $(CONF)

verify: ## 一键验证生产拆分部署(docker + 两进程)
	./scripts/verify-split-deploy.sh

test: ## 跑单测
	go test ./...

build: ## 编译全部
	go build ./...

fmt: ## 格式化
	gofmt -w internal cmd

vet: ## 静态检查
	go vet ./...

tidy: ## 整理依赖
	go mod tidy
