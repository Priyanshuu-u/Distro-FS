.PHONY: help build test lint proto fmt run-master run-worker

help:
	@echo "Targets:"
	@echo "  build       Build master, worker, and cli binaries"
	@echo "  test        Run all unit tests"
	@echo "  lint        Run go vet on all packages"
	@echo "  proto       Generate protobuf stubs (requires protoc)"
	@echo "  fmt         Format Go code"
	@echo "  run-master  Run master service locally"
	@echo "  run-worker  Run worker service locally"

build:
	go build -o bin/master ./cmd/master
	go build -o bin/worker ./cmd/worker
	go build -o bin/distro-fs ./cmd/cli

test:
	go test ./...

lint:
	go vet ./...

proto:
	./tools/genproto.sh

fmt:
	go fmt ./...

run-master:
	go run ./cmd/master --id master1 --grpc-port 8080 --http-port 8081

run-worker:
	go run ./cmd/worker --id worker1 --grpc-port 9000 --http-port 9001 --master-grpc localhost:8080 --master-http http://localhost:8081
