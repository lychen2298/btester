#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
mkdir -p "$ROOT/proto/generated/go" "$ROOT/proto/descriptor"

PROTO_PATH="$ROOT/proto/source"

protoc \
  --proto_path="$PROTO_PATH" \
  --go_out="$ROOT" \
  --go_opt=module=btester \
  "$PROTO_PATH"/*.proto

protoc \
  --proto_path="$PROTO_PATH" \
  --include_imports \
  --descriptor_set_out="$ROOT/proto/descriptor/trading.desc" \
  "$PROTO_PATH"/*.proto
