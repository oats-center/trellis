# Sourced by each test entry point after it sets root. GitHub Actions owns
# and cleans RUNNER_TEMP per job. Keep local builds and test installations
# under target/ by default, since /tmp may be a small RAM disk.
export TMPDIR="${TMPDIR:-${RUNNER_TEMP:-$root/target/tmp}}"
mkdir -p "$TMPDIR"
