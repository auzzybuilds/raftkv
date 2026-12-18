.PHONY: build test race bench fmt vet docker-up docker-down clean

GO ?= go

build:
	$(GO) build -o bin/raftkv ./cmd/raftkv
	$(GO) build -o bin/raftctl ./cmd/raftctl
	$(GO) build -o bin/benchload ./cmd/benchload

test:
	$(GO) test -count=1 ./...

race:
	$(GO) test -race -count=1 ./...

bench:
	$(GO) test -run '^$$' -bench . -benchmem -benchtime=1s ./internal/raft

fmt:
	gofmt -w .

vet:
	$(GO) vet ./...

docker-up:
	docker compose up -d --build

docker-down:
	docker compose down -v --remove-orphans

clean:
	rm -rf bin data
