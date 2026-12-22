#!/usr/bin/env bash
set -euo pipefail

# Delay only after endpoint setup, inside the network namespace created below.
if [[ $1 == start || $1 == stop ]]; then
  [[ ${WINDOW_PARENT_NET:-} =~ ^net:\[[0-9]+\]$ &&
    $WINDOW_PARENT_NET != "$(readlink /proc/self/ns/net)" ]] || exit 1
  case "$WINDOW_DELAY_MS" in
    0) exit 0 ;;
    5|10) ;;
    *) exit 1 ;;
  esac
  if [[ $1 == start ]]; then
    exec tc qdisc add dev lo root netem delay "${WINDOW_DELAY_MS}ms" limit 4096
  fi
  tc -s qdisc show dev lo
  exec tc qdisc del dev lo root
fi

export WINDOW_PARENT_NET=$(readlink /proc/self/ns/net)
export WINDOW_DELAY_MS=$4
exec unshare --user --map-current-user --keep-caps --net sh -ec '
  ip link set lo up
  exec node paper/experiments/platform/telemetry.mjs "$1" "$2" "$3" window
' sh "$1" "$2" "$3"
