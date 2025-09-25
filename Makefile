BINARY ?= elasticsync
BIN_DIR ?= bin

.PHONY: build build-linux build-static clean

build:
	go build -o $(BIN_DIR)/$(BINARY) ./cmd/elasticsync

build-linux:
	GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o $(BIN_DIR)/$(BINARY)_linux_amd64 ./cmd/elasticsync

build-static: build-linux
	@echo "已使用 CGO_ENABLED=0 构建静态链接的 Linux 可执行文件，位于 $(BIN_DIR)/$(BINARY)_linux_amd64"

clean:
	rm -rf $(BIN_DIR)
