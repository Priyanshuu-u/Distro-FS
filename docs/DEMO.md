# Demo Playbook

This project includes a Windows demo script:

- `scripts/demo/windows-e2e.cmd`

## Goal

Show:
- HTTP and gRPC control paths both work
- gRPC chunk upload/download integrity
- failure detection (`active -> dead`)
- node recovery (`dead -> active`)

## Run

1. Start master + two workers.
2. In a separate `cmd` terminal:
```bat
scripts\demo\windows-e2e.cmd
```
3. Follow prompts for the manual failure and recovery steps.
4. In step `[5/7]`, paste the File ID printed in step `[4/7]` when prompted.
5. In step `[6/7]`, you can enter `9000` or `9003` for deterministic worker kill.

## Screenshot Checklist

Capture and save these two screenshots:

1. Healthy cluster status:
- target path: `docs/screenshots/01-cluster-healthy.png`
- include terminal line showing: `active_nodes:2`, `dead_nodes:0`

2. Failure detected status:
- target path: `docs/screenshots/02-node-failure-detected.png`
- include terminal line showing: `active_nodes:1`, `dead_nodes:1`

Optional:
- recovery screenshot with `active_nodes:2`, `dead_nodes:0`
