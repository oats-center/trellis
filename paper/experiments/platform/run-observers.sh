#!/usr/bin/env bash
set -euo pipefail
exec unshare --user --map-current-user --keep-caps --net sh -ec '
  ip link set lo up
  exec timeout 850 node paper/experiments/platform/observers.mjs "$@"
' sh "$@"
