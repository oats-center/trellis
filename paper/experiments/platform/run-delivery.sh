#!/usr/bin/env bash
set -euo pipefail
# Run from the repository root. Shape only a fresh network namespace.
export WINDOW_PARENT_NET=$(readlink /proc/self/ns/net)
export WINDOW_DELAY_MS=$3
case "$1" in
  node) command=(node paper/experiments/platform/delivery.mjs) ;;
  rust) command=(target/release/survey-delivery) ;;
  *) exit 1 ;;
esac
case "${5:-}" in
  "") limit=100 ;;
  scale|ordered-scale) limit=240 ;;
  *) echo "Expected optional fifth argument scale or ordered-scale" >&2; exit 1 ;;
esac
out=$(mktemp -d)
trap 'rm -f "$out/run.csv"; rmdir "$out"' EXIT
echo run,workload,mode,index,due_ms,emit_ms,receive_ms,end_ms,data_frames,credit_requests,vehicle > "$4"
for ((run=1;run<=$2;run++)); do
  unshare --user --map-current-user --keep-caps --net sh -ec '
    ip link set lo up
    "$@"
    bash paper/experiments/platform/run-window.sh stop
  ' sh timeout "$limit" "${command[@]}" "$run" "$out/run.csv" "${5:-}"
  cat "$out/run.csv" >> "$4"
  echo "$1 $3 ms run $run complete"
done
