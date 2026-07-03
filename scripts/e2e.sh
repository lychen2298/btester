#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

go build ./cmd/exchange-simulator ./cmd/order-agent ./cmd/marketdata-agent ./cmd/template-tool

./exchange-simulator -mode stateful-match > /tmp/btester-sim.log 2>&1 &
SIM_PID=$!
trap 'kill "$SIM_PID" 2>/dev/null || true' EXIT
sleep 1

./marketdata-agent -scenario scenarios/local.yaml -summary summary-md.json &
MD_PID=$!
sleep 1

./order-agent -scenario scenarios/local.yaml -summary summary-order.json
wait "$MD_PID" || true

curl -fsS http://127.0.0.1:19090/state
echo
