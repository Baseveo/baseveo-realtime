.PHONY: build test lint check

build:
	go build -o bin/realtime ./cmd/realtime

test:
	go test -race ./...

lint:
	golangci-lint run ./...

check: lint test build
