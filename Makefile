.PHONY: test test-nocache test-race format install

test:
	go test -p 1 ./...

test-nocache:
	go test -p 1 -count=1 ./...

test-race:
	go test -p 1 -race -count=1 ./...

format:
	go fmt ./...

install:
	go install -ldflags="-s -w" -v ./cmd/*
