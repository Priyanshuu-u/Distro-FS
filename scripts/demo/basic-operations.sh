#!/usr/bin/env bash
set -euo pipefail

MASTER="${MASTER:-http://localhost:8081}"
CLI="${CLI:-./bin/distro-fs}"

"$CLI" --master "$MASTER" upload ./testdata/small.txt
"$CLI" --master "$MASTER" list
"$CLI" --master "$MASTER" status
