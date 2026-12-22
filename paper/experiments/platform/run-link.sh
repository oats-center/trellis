#!/usr/bin/env bash
set -euo pipefail
# Only the new namespace gets a queueing discipline.
exec unshare --user --map-current-user --keep-caps --net sh -ec '
  ip link set lo up
  exec node paper/experiments/platform/telemetry.mjs "$1" "$2" field "$3" "$4" "$5" "$6"
' sh "$1" "${2:-4}" "$(readlink /proc/self/ns/net)" "${3:-pair}" "${4:-1500}" "${5:-}"
