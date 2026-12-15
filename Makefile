BINARY  := raftlab
PKG     := ./cmd/raftlab
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X main.version=$(VERSION)

.PHONY: all build test race lint fmt vet demo clean

all: fmt vet lint test build

build:
	go build -trimpath -ldflags "$(LDFLAGS)" -o bin/$(BINARY) $(PKG)

test:
	go test ./...

race:
	go test -race ./...

lint:
	golangci-lint run ./...

fmt:
	gofmt -l -w .

vet:
	go vet ./...

demo: build
	./bin/$(BINARY) serve -token demo -warmup 2s

clean:
	rm -rf bin dist
