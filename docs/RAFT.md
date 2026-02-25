# Raft Notes

`pkg/raft` provides:
- Leader election with randomized election timeout
- RequestVote and AppendEntries handlers
- Log replication using `nextIndex` and `matchIndex`
- Commit advancement on majority replication
- State machine application loop
- Durable hard state + log storage (`badgerStorage`)
- Snapshot creation + InstallSnapshot handling
- gRPC transport for multi-master clusters
- In-memory `localTransport` for deterministic tests

Notes:
- `--raft-peers` wires up gRPC transport between masters
- Snapshotting is threshold-driven via `--raft-snapshot-threshold`
