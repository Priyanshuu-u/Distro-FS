# DistroFS Architecture

## Control plane
- Master nodes maintain namespace metadata and placement decisions.
- Raft provides leader election and serialized metadata mutation.
- A consistent hash ring determines primary placement and replica candidates.

## Data plane
- Files are chunked (default 64 MiB).
- Chunks are replicated or erasure-coded across worker nodes.
- Workers store chunk blobs on local disk with checksum verification.

## Durability and integrity
- Metadata is persisted in BadgerDB.
- Chunks are addressed by IDs and validated using SHA-256 checksums.
- Optional compression and AES-GCM encryption are available in the chunk pipeline.

## Observability
- Health endpoints for master and worker.
- Prometheus endpoint planned for metrics (master and worker).

## Implementation status
- Core libraries and interfaces are implemented.
- Master and worker gRPC servers are wired from generated protobuf contracts.
- Dead-node detection with automatic best-effort re-replication is implemented.
