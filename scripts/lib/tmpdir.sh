# Sourced by every test and check entry point, after it sets `root`.
#
# Tests never use the system /tmp. A caller's TMPDIR is kept; otherwise CI
# runners use RUNNER_TEMP on disk and local runs use an ignored folder in
# the checkout.
export TMPDIR="${TMPDIR:-${RUNNER_TEMP:-$root/target/tmp}}"
mkdir -p "$TMPDIR"
