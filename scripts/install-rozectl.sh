#!/usr/bin/env bash
set -euo pipefail

roze_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
build_root="${ROZECTL_BUILD_DIR:-${XDG_CACHE_HOME:-${HOME:?set HOME or ROZECTL_BUILD_DIR}/.cache}/rozectl/install}"
mkdir -p -- "$build_root/tmp" "$build_root/target"
build_root="$(cd -- "$build_root" && pwd -P)"
cd -- "$roze_root"

printf 'Building rozectl in %s\n' "$build_root" >&2
TMPDIR="$build_root/tmp" \
CARGO_BUILD_BUILD_DIR="$build_root/target" \
CARGO_NET_GIT_FETCH_WITH_CLI=true \
RUSTC_WRAPPER='' \
RUSTC_WORKSPACE_WRAPPER='' \
    cargo install --locked --target-dir "$build_root/target" --path apps/rozectl "$@"
