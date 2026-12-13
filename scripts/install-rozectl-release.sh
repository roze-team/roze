#!/usr/bin/env bash
set -euo pipefail

tag="${1:-v1.0.0}"
assets_dir="${2:-}"
if [[ ! "$tag" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  printf 'Expected a stable release tag such as v1.0.0\n' >&2
  exit 2
fi
if [[ "$(uname -s):$(uname -m)" != Linux:x86_64 ]]; then
  printf 'This installer requires Linux x86-64.\n' >&2
  exit 2
fi

cargo_bin="${CARGO_HOME:-$HOME/.cargo}/bin"
default_bin="$HOME/.local/bin"
if [[ "$(command -v rozectl || true)" == "$cargo_bin/rozectl" ]]; then
  default_bin="$cargo_bin"
fi
bin_dir="${ROZECTL_INSTALL_DIR:-$default_bin}"
mkdir -p -- "$bin_dir"
work_dir="$(mktemp -d "$bin_dir/.rozectl-install.XXXXXXXX")"
trap 'rm -f -- "$work_dir/rozectl" "$work_dir/rozectl-linux-x86_64.tar.gz" "$work_dir/SHA256SUMS"; rmdir -- "$work_dir"' EXIT

archive=rozectl-linux-x86_64.tar.gz
if [[ -n "$assets_dir" ]]; then
  cp -- "$assets_dir/$archive" "$assets_dir/SHA256SUMS" "$work_dir/"
else
  base="https://github.com/roze-team/roze/releases/download/$tag"
  for asset in "$archive" SHA256SUMS; do
    curl --fail --silent --show-error --location --output "$work_dir/$asset" "$base/$asset"
  done
fi

checksum="$(awk -v asset="$archive" '$2 == asset || $2 == "*" asset { print $1 }' "$work_dir/SHA256SUMS")"
if [[ ! "$checksum" =~ ^[a-f0-9]{64}$ ]]; then
  printf 'Expected one SHA-256 checksum for %s\n' "$archive" >&2
  exit 1
fi
(cd -- "$work_dir"; printf '%s *%s\n' "$checksum" "$archive" | sha256sum --check --strict)
tar -xOzf "$work_dir/$archive" -- rozectl > "$work_dir/rozectl"
chmod 755 "$work_dir/rozectl"
if [[ "$("$work_dir/rozectl" --version)" != "rozectl ${tag#v}" ]]; then
  printf 'The binary version does not match %s\n' "$tag" >&2
  exit 1
fi

if [[ -f "$bin_dir/rozectl" ]]; then
  backup="$(mktemp "$bin_dir/.rozectl-previous.XXXXXXXX")"
  cp -p -- "$bin_dir/rozectl" "$backup"
  printf 'Previous executable saved at %s\n' "$backup"
fi
mv -fT -- "$work_dir/rozectl" "$bin_dir/rozectl"
printf 'Installed %s at %s\n' "$tag" "$bin_dir/rozectl"
"$bin_dir/rozectl" --version
