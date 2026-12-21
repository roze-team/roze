#!/usr/bin/env bash
# Linux: share the same lock across repositories on a build worker.
set -euo pipefail

if [[ $# != 1 || ! $1 =~ ^[a-zA-Z0-9_-]+$ ]]; then
  echo "Usage: bash build-service.sh PACKAGE" >&2
  exit 2
fi
jobs=${ROZE_BUILD_JOBS:-1}
min_mib=${ROZE_MIN_AVAILABLE_MIB:-4096}
lock=${ROZE_BUILD_LOCK:-"$HOME/.roze-build.lock"}
if [[ ! $jobs =~ ^[1-9][0-9]{0,3}$ || ! $min_mib =~ ^[1-9][0-9]{0,8}$ ]]; then
  echo "Expected positive integer jobs and minimum available MiB" >&2
  exit 2
fi

exec 9>>"$lock"
flock 9
available=$(awk '$1 == "MemAvailable:" {print int($2 / 1024)}' /proc/meminfo)
if [[ ! $available =~ ^[0-9]+$ ]]; then
  echo "Cannot determine Linux MemAvailable" >&2
  exit 1
fi

# The effective limit may be set on a parent of the current cgroup.
group=$(awk -F: '$1 == "0" {print $3}' /proc/self/cgroup)
if [[ -n $group && -e /sys/fs/cgroup/cgroup.controllers ]]; then
  dir="/sys/fs/cgroup${group%/}"
  while [[ $dir == /sys/fs/cgroup || $dir == /sys/fs/cgroup/* ]]; do
    if [[ -r $dir/memory.max && -r $dir/memory.current ]]; then
      limit=$(<"$dir/memory.max")
      if [[ $limit != max ]]; then
        current=$(<"$dir/memory.current")
        free_mib=$(( (limit - current) / 1048576 ))
        if (( free_mib < available )); then available=$free_mib; fi
      fi
    fi
    dir=${dir%/*}
  done
fi
printf 'package=%s jobs=%s available_mib=%s minimum_mib=%s\n' "$1" "$jobs" "$available" "$min_mib"
if (( available < min_mib )); then
  echo "Insufficient available memory for build" >&2
  exit 1
fi
if [[ ${ROZE_BUILD_PREFLIGHT_ONLY:-0} == 1 ]]; then exit 0; fi
SECONDS=0
result=0
cargo build --locked --release --timings -j "$jobs" -p "$1" || result=$?
printf 'package=%s elapsed_seconds=%s exit=%s\n' "$1" "$SECONDS" "$result"
exit "$result"
