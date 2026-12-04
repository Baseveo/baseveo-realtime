.PHONY: build test test-integration lint check

build:
	go build -o bin/realtime ./cmd/realtime

test:
	go test -race ./...

# Needs BASEVEO_REALTIME_TEST_DATABASE_URL pointing at a disposable database started with
# wal_level=logical, as a superuser: the tests create roles, drop the realtime schema and the
# baseveo_realtime publication, and open replication connections.
test-integration:
	go test -race -count=1 -tags integration ./internal/postgres/...

lint:
	golangci-lint run ./...

check: lint test build
