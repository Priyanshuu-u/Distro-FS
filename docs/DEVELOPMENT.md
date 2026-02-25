# Development Guide

## Prerequisites
- Go 1.23+
- protoc
- protoc-gen-go
- protoc-gen-go-grpc

## Setup
```bash
go mod tidy
make proto
make build
make test
```

## Running locally
```bash
make run-master
make run-worker
```

## Notes
- Master and worker run both gRPC and HTTP listeners.
- Worker->master heartbeats prefer gRPC and can fall back to HTTP.
