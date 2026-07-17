#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

SCENARIO="${SCENARIO:-scenarios/local.yaml}"
TARGET_TPS="${TARGET_TPS:-500000}"
SOURCE_TPS="${SOURCE_TPS:-$((TARGET_TPS * 102 / 100))}"
INSTANCES="${INSTANCES:-1}"
WORKERS="${WORKERS:-4}"
WARMUP="${WARMUP:-20s}"
DURATION="${DURATION:-120s}"
BATCH_MESSAGES="${BATCH_MESSAGES:-128}"
RUN_ID="${RUN_ID:-$(date +%Y%m%d-%H%M%S)}"
RESULTS_DIR="${RESULTS_DIR:-_tmp/perf-acceptance/$RUN_ID}"
BIN_DIR="_tmp/perf-bin"

mkdir -p "$BIN_DIR" "$RESULTS_DIR"
go build -o "$BIN_DIR/perf-endpoint" ./cmd/perf-endpoint

"$BIN_DIR/perf-endpoint" -mode quote-sink -listen "http://127.0.0.1:19001/v1/quotes:batch" \
  -batch "$BATCH_MESSAGES" >"$RESULTS_DIR/quote-sink.log" 2>&1 &
quote_sink_pid=$!

"$BIN_DIR/perf-endpoint" -mode marketdata-source -listen "http://127.0.0.1:19002/v1/marketdata:subscribe" \
  -target-tps "$SOURCE_TPS" -connections "$((INSTANCES * WORKERS))" \
  -batch "$BATCH_MESSAGES" >"$RESULTS_DIR/marketdata-source.log" 2>&1 &
marketdata_source_pid=$!

cleanup() {
  kill "$quote_sink_pid" "$marketdata_source_pid" 2>/dev/null || true
  wait "$quote_sink_pid" "$marketdata_source_pid" 2>/dev/null || true
}
trap cleanup EXIT

sleep 1

RESULTS_DIR="$RESULTS_DIR" \
BTESTER_TARGET_TPS="$TARGET_TPS" \
BTESTER_WORKERS="$WORKERS" \
BTESTER_BATCH_MESSAGES="$BATCH_MESSAGES" \
BTESTER_WARMUP="$WARMUP" \
BTESTER_DURATION="$DURATION" \
  bash scripts/perf.sh all "$SCENARIO" "$INSTANCES"

echo "acceptance reports: $RESULTS_DIR"
