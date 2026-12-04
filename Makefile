VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT  ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo none)
LDFLAGS := -s -w -X main.version=$(VERSION) -X main.commit=$(COMMIT)
STATICCHECK := honnef.co/go/tools/cmd/staticcheck@latest

.PHONY: all build test race lint fmt tidy proto proto-lint tools clean

all: lint test build

build:
	go build -ldflags "$(LDFLAGS)" -o bin/vaultline ./cmd/vaultline

test:
	go test ./...

race:
	go test -race ./...

lint:
	@test -z "$$(gofmt -l .)" || (echo "gofmt needed on:"; gofmt -l .; exit 1)
	go vet ./...
	go run $(STATICCHECK) ./...

fmt:
	gofmt -w .

tidy:
	go mod tidy

# Generated code in gen/ is checked in, so building and CI don't need these
# tools. Run `make tools` once, then `make proto` after editing proto/.
BUF_VERSION           := v1.75.0
PROTOC_GEN_GO_VERSION := v1.36.12
PROTOC_GEN_GO_GRPC_VERSION := v1.6.2
GOBIN                 := $(shell go env GOPATH)/bin

tools:
	go install github.com/bufbuild/buf/cmd/buf@$(BUF_VERSION)
	go install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION)
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC_VERSION)

proto: proto-lint
	PATH="$(GOBIN):$$PATH" buf generate

proto-lint:
	PATH="$(GOBIN):$$PATH" buf lint

clean:
	go clean
	rm -f bin/vaultline
