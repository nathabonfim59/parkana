#!/bin/bash
# Run in a clean Boat checkout from the repository root.
set -euo pipefail
pid=
trap 'if [[ -n $pid ]]; then kill "$pid" 2>/dev/null || true; fi' EXIT

run_npm() {
  timeout 240s npm --prefix grafana/parkana-app "$@" &
  pid=$!
  wait "$pid"
  pid=
}

if [[ ! -d grafana/parkana-app/node_modules ]]; then
  run_npm ci --ignore-scripts --no-fund --no-audit --min-release-age=7
fi
run_npm exec --offline -- prettier --check grafana/parkana-app/src
run_npm run typecheck
run_npm run lint
run_npm run test:ci
run_npm run build

# Grafana keys module.js by plugin version. Give each fork deployment its
# own URL while keeping the package version for normal release builds.
if [[ ${PARKANA_APM_DEV_BUILD:-} == 1 ]]; then
  timeout 10s node -e '
    const fs = require("node:fs");
    const path = "grafana/parkana-app/dist/plugin.json";
    const plugin = JSON.parse(fs.readFileSync(path, "utf8"));
    plugin.info.version += "-dev." + Date.now();
    fs.writeFileSync(path, JSON.stringify(plugin, null, 2) + "\n");
    console.log("Grafana dev build", plugin.info.version);
  '
fi
