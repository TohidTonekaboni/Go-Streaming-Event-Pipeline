.PHONY: build test race bench run

build:
	go build -o bin/sink ./cmd/sink

test:
	go test ./...

race:
	go test -race ./...

bench:
	go test -run=^$$ -bench=. -benchmem ./...

run:
	go run ./cmd/sink
