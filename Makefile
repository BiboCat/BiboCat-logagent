# logagent 构建与测试
#
# 注意：这个 Makefile 面向 Linux/macOS 或 WSL。在原生 Windows 上
# 请直接调用 go 命令（见 README「快速开始」）。

BINARY  := logagent
BIN_DIR := bin
VERSION ?= 0.2.4
LDFLAGS := -s -w -X logagent/internal/version.Version=$(VERSION)

.PHONY: all build cross test test-race vet fmt fmt-check docs chaos chaos-rotate chaos-full check clean

all: fmt-check vet docs test build

## 编译本机平台
build:
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/$(BINARY) ./cmd/logagent
	@echo "built $(BIN_DIR)/$(BINARY)"

## 交叉编译目标平台
cross:
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "$(LDFLAGS)" \
		-o $(BIN_DIR)/$(BINARY)-linux-amd64 ./cmd/logagent
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags "$(LDFLAGS)" \
		-o $(BIN_DIR)/$(BINARY)-linux-arm64 ./cmd/logagent
	@echo "built $(BIN_DIR)/$(BINARY)-linux-{amd64,arm64}"

## 单元测试（含竞态检测——这是 Go 最值钱的工具，别省）
test:
	go test ./...

test-race:
	go test -race ./...

vet:
	go vet ./...

fmt:
	gofmt -w cmd internal

## 只检查不修改（CI 用这个；本地想自动改就用 make fmt）
fmt-check:
	@out="$$(gofmt -l cmd internal)"; \
	if [ -n "$$out" ]; then \
		echo "以下文件未格式化，请执行 make fmt："; echo "$$out"; exit 1; \
	fi

## 检查文档间的链接与锚点（防止出现悬空引用）
docs:
	python3 tools/checkdocs.py

## 混沌测试：按预设间隔强杀并重启，检查序号覆盖、位置键稳定性和键冲突
chaos: build
	python3 tools/chaos/run.py --binary ./$(BIN_DIR)/$(BINARY)

## 混沌测试：SIGUSR1 风暴 + 每 100ms rename 轮转（持续 10s）
chaos-rotate: build
	python3 tools/chaos/run.py --binary ./$(BIN_DIR)/$(BINARY) \
		--count 20000 --rate 2000 --kills 0 \
		--rotate-every 0.1 --sigusr1-every 0.002

## 混沌测试：轮转 + kill -9 + SIGUSR1 + SIGTERM 组合场景
chaos-full: build
	python3 tools/chaos/run.py --binary ./$(BIN_DIR)/$(BINARY) \
		--count 20000 --rate 2000 --kills 8 \
		--rotate-every 0.2 --sigusr1-every 0.01

## 只校验示例配置
check:
	./$(BIN_DIR)/$(BINARY) --check --config configs/logagent.example.json

clean:
	rm -rf $(BIN_DIR)
	go clean -testcache

.PHONY: package
package: cross
	python3 packaging/build.py $(VERSION)
	cd dist && sha256sum -c SHA256SUMS
