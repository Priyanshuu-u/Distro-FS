# API Reference

Current baseline supports both HTTP and gRPC.

## Master HTTP API

- `GET /health`
- `POST /v1/nodes/register`
- `POST /v1/nodes/heartbeat`
- `POST /v1/files/upload-plan`
- `GET /v1/files`
- `GET /v1/files/{file_id}`
- `DELETE /v1/files/{file_id}`
- `GET /v1/status`

## Worker HTTP API

- `GET /health`
- `GET /v1/chunks`
- `PUT /v1/chunks/{chunk_id}`
- `GET /v1/chunks/{chunk_id}`
- `DELETE /v1/chunks/{chunk_id}`

## gRPC

Implemented services:
- `distrofs.v1.MasterService`
- `distrofs.v1.WorkerService`

Contracts are declared in:
- `proto/common.proto`
- `proto/master.proto`
- `proto/worker.proto`
- `proto/raft.proto`
