#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT="$ROOT/proto/gen"

mkdir -p "$OUT"

protoc \
  --proto_path="$ROOT/proto" \
  --go_out="$OUT" \
  --go_opt=paths=source_relative \
  --go-grpc_out="$OUT" \
  --go-grpc_opt=paths=source_relative \
  "$ROOT/proto/common.proto" \
  "$ROOT/proto/master.proto" \
  "$ROOT/proto/worker.proto" \
  "$ROOT/proto/raft.proto"

echo "protobuf stubs generated in $OUT"
