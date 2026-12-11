# Sourced by every test and check entry point, after it sets `root`.
#
# A caller's TMPDIR is kept. In GitHub Actions, tests' runtime state goes to a
# folder for this job under /tmp, and stale folders from older runs are purged
# up front so ramdisk usage stays bounded. Everywhere else the default is an
# ignored folder in the checkout, never /tmp.
if [[ -z "${TMPDIR:-}" ]]; then
  if [[ "${GITHUB_ACTIONS:-}" == true && -d /tmp && -w /tmp ]]; then
    TMPDIR="/tmp/trellis-ci-${GITHUB_RUN_ID:-0}-${GITHUB_RUN_ATTEMPT:-0}-${GITHUB_JOB:-job}"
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
