GO      ?= go
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS  = -s -w -X main.version=$(VERSION)
BIN      = bin/rpcprobe

.PHONY: build test lint fmt vet run-example integration clean

build:
	$(GO) build -ldflags "$(LDFLAGS)" -o $(BIN) ./cmd/rpcprobe

test:
	$(GO) test -race -count=1 ./...

integration:
	RPCPROBE_INTEGRATION=1 $(GO) test -count=1 -run Integration -v ./internal/probe/

vet:
	$(GO) vet ./...

fmt:
	gofmt -l -w .

lint: vet
	@out=$$(gofmt -l .); if [ -n "$$out" ]; then echo "gofmt needed on:"; echo "$$out"; exit 1; fi

run-example: build
	$(BIN) check --endpoints examples/endpoints.txt

clean:
	rm -rf bin dist
