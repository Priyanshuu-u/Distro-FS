#!/usr/bin/env bash
set -euo pipefail

go mod tidy
echo "Install protobuf plugins if needed:"
echo "  go install google.golang.org/protobuf/cmd/protoc-gen-go@latest"
echo "  go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest"
