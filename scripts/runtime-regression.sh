#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
packages=(roze-redis roze-cache roze-local-cache roze-http roze-rpc roze-gateway
          roze-context roze-middleware rozectl roze-db roze-mq roze-singleflight
          roze-config roze-resilience)
args=(--locked --features roze-cache/layered)
for package in "${packages[@]}"; do args+=(-p "$package"); done
cargo fmt --all --check
cargo test "${args[@]}" --lib --bins
cargo clippy "${args[@]}" --all-targets -- -D warnings
if [[ -n "${ROZE_TEST_REDIS_URL:-}" ]]; then
  cargo test "${args[@]}" --lib redis_round_trip -- --ignored
else
  echo 'SKIP Redis integration: ROZE_TEST_REDIS_URL is unset'
fi
