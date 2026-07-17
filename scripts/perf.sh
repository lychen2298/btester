#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

ROLE="${1:-all}"
SCENARIO="${2:-scenarios/local.yaml}"
INSTANCES="${3:-1}"
RUN_ID="${RUN_ID:-$(date +%Y%m%d-%H%M%S)}"
RESULTS_DIR="${RESULTS_DIR:-_tmp/perf-results/$RUN_ID}"
BIN_DIR="_tmp/perf-bin"

case "$ROLE" in
  quote|marketdata|all) ;;
  *) echo "usage: $0 [quote|marketdata|all] [scenario] [instances]" >&2; exit 2 ;;
esac

mkdir -p "$BIN_DIR" "$RESULTS_DIR"
go build -o "$BIN_DIR/order-agent" ./cmd/order-agent
go build -o "$BIN_DIR/marketdata-agent" ./cmd/marketdata-agent
go build -o "$BIN_DIR/perf-aggregate" ./cmd/perf-aggregate

pids=()

launch_group() {
  local kind="$1"
  local binary="$2"
  local prefix="$3"
  for ((instance_id=0; instance_id<INSTANCES; instance_id++)); do
    BTESTER_INSTANCE_ID="$instance_id" \
    BTESTER_INSTANCE_COUNT="$INSTANCES" \
      "$binary" -engine performance -scenario "$SCENARIO" \
      -summary "$RESULTS_DIR/$prefix-$instance_id.json" \
      >"$RESULTS_DIR/$prefix-$instance_id.log" 2>&1 &
    pids+=("$!")
  done
}

if [[ "$ROLE" == "marketdata" || "$ROLE" == "all" ]]; then
  launch_group marketdata "$BIN_DIR/marketdata-agent" marketdata
fi
if [[ "$ROLE" == "all" ]]; then
  sleep 1
fi
if [[ "$ROLE" == "quote" || "$ROLE" == "all" ]]; then
  launch_group quote "$BIN_DIR/order-agent" quote
fi

status=0
for pid in "${pids[@]}"; do
  if ! wait "$pid"; then
    status=1
  fi
done

if [[ "$ROLE" == "quote" || "$ROLE" == "all" ]]; then
  "$BIN_DIR/perf-aggregate" "$RESULTS_DIR"/quote-*.json > "$RESULTS_DIR/quote-aggregate.json"
  cat "$RESULTS_DIR/quote-aggregate.json"
fi
if [[ "$ROLE" == "marketdata" || "$ROLE" == "all" ]]; then
  "$BIN_DIR/perf-aggregate" "$RESULTS_DIR"/marketdata-*.json > "$RESULTS_DIR/marketdata-aggregate.json"
  cat "$RESULTS_DIR/marketdata-aggregate.json"
fi

exit "$status"
