#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
mkdir -p "$ROOT/proto/generated/go" "$ROOT/proto/descriptor"

protoc \
  --go_out="$ROOT/proto/generated/go" \
  --go_opt=paths=source_relative \
  "$ROOT"/proto/source/*.proto

protoc \
  --include_imports \
  --descriptor_set_out="$ROOT/proto/descriptor/trading.desc" \
  "$ROOT"/proto/source/*.proto
