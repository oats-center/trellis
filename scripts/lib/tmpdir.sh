# Sourced by every test and check entry point, after it sets `root`.
#
# A caller's TMPDIR is kept. In GitHub Actions, tests' runtime state (PostgreSQL
# clusters, JetStream stores) goes to a folder for this job under RUNNER_TEMP on
# disk — never the container's /tmp tmpfs ramdisk, where concurrent 32-50 MB
# PGDATA clusters and retained failure workdirs can exhaust memory and OOM the
# runner host. Ephemeral test PostgreSQL disables fsync and full_page_writes, so
# disk runs without sync stalls. Any legacy /tmp/trellis-ci-* ramdisk folders
# from older runs are also purged. Everywhere else the default is an ignored
# folder in the checkout, never /tmp.
if [[ -z "${TMPDIR:-}" ]]; then
  if [[ "${GITHUB_ACTIONS:-}" == true && -n "${RUNNER_TEMP:-}" && -d "${RUNNER_TEMP}" && -w "${RUNNER_TEMP}" ]]; then
    TMPDIR="${RUNNER_TEMP}/tci-${GITHUB_RUN_ID:-0}-${GITHUB_RUN_ATTEMPT:-0}-${GITHUB_JOB:-job}"
    # Later steps of the same job share its folder.
    for stale in "${RUNNER_TEMP}"/tci-* /tmp/trellis-ci-*; do
      [[ "$stale" != "$TMPDIR" && -f "$stale/.trellis-ci-job" ]] && rm -rf "${stale:?}"
    done
    unset stale
    mkdir -p "$TMPDIR"
    : > "$TMPDIR/.trellis-ci-job"
  elif [[ "${GITHUB_ACTIONS:-}" == true && -d /tmp && -w /tmp ]]; then
    TMPDIR="/tmp/trellis-ci-${GITHUB_RUN_ID:-0}-${GITHUB_RUN_ATTEMPT:-0}-${GITHUB_JOB:-job}"
    for stale in /tmp/trellis-ci-*; do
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
