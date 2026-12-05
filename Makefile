GO ?= go
GOFLAGS ?= -trimpath -ldflags "-s -w"

.PHONY: proto build test all
all: build

# regenerate the protobuf Go code (build does NOT need protoc: gen/ is committed)
proto:
	protoc --go_out=. --go_opt=module=github.com/easydev-org/agentkit protocol/agentkit.proto

build:
	$(GO) build ./...

test:
	$(GO) test ./...
