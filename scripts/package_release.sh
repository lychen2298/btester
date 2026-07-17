#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

VERSION="${VERSION:-dev}"
OUT="release"
rm -rf "$OUT"
mkdir -p "$OUT/bin"

go build -o "$OUT/bin/exchange-simulator" ./cmd/exchange-simulator
go build -o "$OUT/bin/order-agent" ./cmd/order-agent
go build -o "$OUT/bin/marketdata-agent" ./cmd/marketdata-agent
go build -o "$OUT/bin/perf-aggregate" ./cmd/perf-aggregate
go build -o "$OUT/bin/perf-endpoint" ./cmd/perf-endpoint

cp -R controller scenarios templates data proto scripts README.md "$OUT/"
printf '%s\n' "$VERSION" > "$OUT/VERSION"

(
  cd "$OUT"
  find . -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 shasum -a 256 > SHA256SUMS
)

echo "release written to $OUT"
