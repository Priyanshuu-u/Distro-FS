#!/usr/bin/env bash
set -euo pipefail

for f in .run/*.pid; do
  [ -f "$f" ] || continue
  kill "$(cat "$f")" || true
  rm -f "$f"
done

echo "local cluster stopped"
