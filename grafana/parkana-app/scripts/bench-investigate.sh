#!/bin/bash
# Run from the repository root on a Boat test VM.
set -euo pipefail
pid=
trap 'if [[ -n $pid ]]; then kill "$pid" 2>/dev/null || true; fi' EXIT
timeout 240s go build -o /tmp/apm-parkana ./cmd/parkana
timeout 600s /tmp/apm-parkana -data.dir=/tmp/investigate-data -http.addr=127.0.0.1:33615 -ingest.flush-interval=3s -ingest.upload-interval=3s -ingest.upload-max-age=10s >/tmp/parkana-bench.log 2>&1 &
pid=$!
timeout 540s python3 grafana/parkana-app/scripts/bench-investigate.py "$@"
