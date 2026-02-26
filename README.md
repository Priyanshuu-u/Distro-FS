# DistroFS

Production-grade distributed file system baseline with Raft-backed metadata, consistent hashing, replication-aware upload planning, and worker chunk storage.

Video Demo: https://youtu.be/49OZCwxCXow?si=qiHZO7fuiJg2mz6X

## Highlights

- Raft core package with leader election and log replication (`pkg/raft`)
- Consistent hash ring with virtual nodes (`pkg/consistent_hash`)
- Erasure coding primitives via Reed-Solomon (`pkg/erasure`)
- Chunk pipeline primitives: splitting, SHA-256 checksums, compression, AES-GCM encryption (`pkg/chunk`)
- Metadata state + BadgerDB persistence (`pkg/metadata`)
- Master, worker, and CLI binaries (`cmd/master`, `cmd/worker`, `cmd/cli`)
- Protobuf contracts for full gRPC API (`proto/*.proto`)
- SDK scaffolding in Go/Python/Java (`sdk/`)
- Docker, Kubernetes, CI scaffolding

## Quick Start

### Prerequisites

- Go 1.23+
- protobuf toolchain (`protoc`, `protoc-gen-go`, `protoc-gen-go-grpc`)

### Build and Test

```bash
make proto
make build
make test
```

### Run Local Cluster

```bash
./bin/master --id master1 --grpc-port 8080 --http-port 8081 --data-dir ./data/master1
./bin/worker --id worker1 --grpc-port 9000 --http-port 9001 --master-grpc localhost:8080 --master-http http://localhost:8081 --data-dir ./data/worker1
./bin/worker --id worker2 --grpc-port 9003 --http-port 9002 --master-grpc localhost:8080 --master-http http://localhost:8081 --data-dir ./data/worker2
```

### Multi-Master Raft (3 nodes)

```bash
./bin/master --id master1 --grpc-port 8080 --http-port 8081 --data-dir ./data/master1 --raft-peers "master1=localhost:8080,master2=localhost:8082,master3=localhost:8084"
./bin/master --id master2 --grpc-port 8082 --http-port 8083 --data-dir ./data/master2 --raft-peers "master1=localhost:8080,master2=localhost:8082,master3=localhost:8084"
./bin/master --id master3 --grpc-port 8084 --http-port 8085 --data-dir ./data/master3 --raft-peers "master1=localhost:8080,master2=localhost:8082,master3=localhost:8084"
```

### CLI Examples

```bash
./bin/distro-fs --master http://localhost:8081 upload ./testdata/small.txt
./bin/distro-fs --master http://localhost:8081 list
./bin/distro-fs --master http://localhost:8081 status
./bin/distro-fs --protocol grpc --master-grpc localhost:8080 status
./bin/distro-fs --protocol grpc --master-grpc localhost:8080 upload ./testdata/small.txt --erasure
```

## API Surfaces

- Master and worker expose both HTTP and gRPC APIs.
- CLI supports HTTP (`--protocol http`) and gRPC (`--protocol grpc`) control paths.
- Worker chunk transfer path uses gRPC streaming.
- Prometheus metrics at `http://<master>:8081/metrics` and `http://<worker>:9001/metrics`.

## Project Docs

- `docs/ARCHITECTURE.md`
- `docs/RAFT.md`
- `docs/API.md`
- `docs/DEPLOYMENT.md`
- `docs/PERFORMANCE.md`
- `docs/DEMO.md`

## Status

Current implementation is a production-style baseline focused on core distributed systems primitives plus end-to-end local operability.

## Erasure Coding Data Path

- CLI supports `--erasure` uploads using Reed-Solomon (default 4+2).
- Shards are stored as `chunkID-shard-N` on workers.
- Download reconstructs from available shards.
- Re-replication of missing shards is triggered on node failure.

## Demo

- Runbook: `docs/DEMO.md`
- Windows script: `scripts/demo/windows-e2e.cmd`
- Screenshot targets:
  - `docs/screenshots/01-cluster-healthy.png`
  - `docs/screenshots/02-node-failure-detected.png`

## Observability

### Metrics (Prometheus)

- Master: `http://localhost:8081/metrics`
- Worker: `http://localhost:9001/metrics`

### Tracing (OpenTelemetry)

Enable stdout tracing and run services:

```bash
set OTEL_TRACES_STDOUT=1
```

## Maintenance Jobs

Master runs periodic jobs:
- Rebalance: moves chunks from hot to cold workers
- GC: deletes orphaned chunks not referenced by metadata

Flags:
- `--rebalance-interval` (default: 10m)
- `--rebalance-threshold` (default: 0.15)
- `--rebalance-max-moves` (default: 8)
- `--gc-interval` (default: 15m)

Manual triggers (gRPC):
- `RebalanceCluster`
- `GarbageCollect`

## ACL, Quota, Audit

### Auth headers

HTTP:
- `X-User` (defaults to `admin`)
- `X-Namespace` (defaults to `default`)

gRPC metadata:
- `x-user`
- `x-namespace`

CLI flags:
- `--user`
- `--namespace`

### Namespace management (HTTP)

- `GET /v1/namespaces` (admin only)
- `POST /v1/namespaces` (admin only)
- `GET /v1/namespaces/{name}`

### Quota enforcement

Namespace quota is enforced on uploads. Set `quota` when creating namespaces.

### Audit log

Audit entries are appended to `data/master/audit.log` (JSON lines).

## Known Limitations / Next Steps

- Erasure coding requires at least `data_shards + parity_shards` workers (default 6).
- Erasure shard rebalancing is not implemented (only re-replication on failure).
- SDKs beyond the Go client are scaffolds.

## Contact

Priyanshu Rajpurohit  
Email: priyanshurajpurohit14@gmail.com  
GitHub: github.com/Priyanshuu-u

## License

MIT
