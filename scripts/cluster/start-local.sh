#!/usr/bin/env bash
set -euo pipefail

mkdir -p .run

go run ./cmd/master --id master1 --grpc-port 8080 --http-port 8081 --data-dir .run/master1 > .run/master1.log 2>&1 &
echo $! > .run/master1.pid

go run ./cmd/worker --id worker1 --grpc-port 9000 --http-port 9001 --master-grpc localhost:8080 --master-http http://localhost:8081 --data-dir .run/worker1 > .run/worker1.log 2>&1 &
echo $! > .run/worker1.pid

go run ./cmd/worker --id worker2 --grpc-port 9003 --http-port 9002 --master-grpc localhost:8080 --master-http http://localhost:8081 --data-dir .run/worker2 > .run/worker2.log 2>&1 &
echo $! > .run/worker2.pid

echo "local cluster started"
