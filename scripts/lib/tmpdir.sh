# Sourced by every test and check entry point, after it sets `root`.
#
# A caller's TMPDIR is kept. In GitHub Actions, tests' runtime state (PostgreSQL
# clusters, JetStream stores) uses /tmp when /tmp has at least 8 GiB available
# (fast local/tmpfs storage), and falls back to RUNNER_TEMP on disk when /tmp is
# a smaller ramdisk where concurrent PGDATA clusters could OOM the runner host.
# Stale job folders in both locations are purged. Everywhere else the default is
# an ignored folder in the checkout, never /tmp.
if [[ -z "${TMPDIR:-}" ]]; then
  if [[ "${GITHUB_ACTIONS:-}" == true ]]; then
    _tmp_avail_mb=0
    if [[ -d /tmp && -w /tmp ]]; then
      _tmp_avail_mb="$(df -Pm /tmp 2>/dev/null | awk 'NR==2 {print $4+0}')"
    fi
    if (( _tmp_avail_mb >= 8192 )); then
      TMPDIR="/tmp/trellis-ci-${GITHUB_RUN_ID:-0}-${GITHUB_RUN_ATTEMPT:-0}-${GITHUB_JOB:-job}"
    elif [[ -n "${RUNNER_TEMP:-}" && -d "${RUNNER_TEMP}" && -w "${RUNNER_TEMP}" ]]; then
      TMPDIR="${RUNNER_TEMP}/tci-${GITHUB_RUN_ID:-0}-${GITHUB_RUN_ATTEMPT:-0}-${GITHUB_JOB:-job}"
    elif [[ -d /tmp && -w /tmp ]]; then
      TMPDIR="/tmp/trellis-ci-${GITHUB_RUN_ID:-0}-${GITHUB_RUN_ATTEMPT:-0}-${GITHUB_JOB:-job}"
    else
      TMPDIR="$root/target/tmp"
    fi
    unset _tmp_avail_mb
    # Later steps of the same job share its folder; purge stale folders from older runs.
    for stale in /tmp/trellis-ci-* "${RUNNER_TEMP:-/nonexistent}"/tci-*; do
      [[ "$stale" != "$TMPDIR" && -f "$stale/.trellis-ci-job" ]] && rm -rf "${stale:?}"
    done
    unset stale
    mkdir -p "$TMPDIR"
    : > "$TMPDIR/.trellis-ci-job"
  else
    TMPDIR="$root/target/tmp"
  fi
fi
export TMPDIR
mkdir -p "$TMPDIR"
