#!/usr/bin/env bash
#
# The verification commands of every pipeline job. CI and local runs use
# this one script, so they cannot drift apart:
#
#   scripts/check.sh <job> [args]   run one job; each pipeline job calls this
#   scripts/check.sh quick          local: CI's fast checking jobs, in order
#   npm test                        local: build once, run every job concurrently
#   npm test -- --all               also the packaging and container-image jobs
#
# In CI each job receives producer-built executables (CI is set). The local run
# builds debug executables, generated artifacts, embedded UIs and npm packages
# once, copies the executables to target/check-bin, then runs the jobs in
# staged mode (TRELLIS_TEST_STAGED=1) against those copies, as CI jobs run the
# producer's: the rust job's Cargo still re-links target/debug, so no job
# executes from there. Each job logs to target/test-logs/.
# Test files run concurrently, sized from the host's cores;
# TRELLIS_TEST_CONCURRENCY and TRELLIS_BROWSER_CONCURRENCY
# override it. TRELLIS_TEST_SKIP_PREPARE=1 skips contract and UI regeneration.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"
temp="${RUNNER_TEMP:-$root/target/check-tmp}"
# Builds that need room use $temp on disk; tests' runtime state follows TMPDIR.
# shellcheck source=lib/tmpdir.sh
source "$root/scripts/lib/tmpdir.sh"

# The fast jobs `npm test` runs by default, and the slower packaging, upgrade
# and container-image jobs `--all` adds.
fast_jobs=(lint clippy rust typescript-checks typescript-tests testkit-tests demos examples browser)
heavy_jobs=(rust-testkit typescript-testkit upgrade images)

# Staged local jobs and CI consumers share the package producer’s build.
# Every job that uses them first makes a worktree resolve its own packages.
build_packages() {
  node ts/tools/link_checkout_modules.ts
  [[ -n "${TRELLIS_TEST_STAGED:-}" || "${TRELLIS_PACKAGES_READY:-}" == 1 ]] || npm run build:packages
}

# The native CLI and server archives, one per binary with its checksum, that
# packaging jobs consume. CI downloads the producer's archives into dist/native;
# locally pack_native packs the debug build, once per run when the jobs are
# staged.
native_version() {
  grep -m1 '^version = ' Cargo.toml | cut -d '"' -f 2
}

pack_native() {
  local version binary archive
  version="$(native_version)"
  mkdir -p dist/native
  for binary in trellis trellis-server; do
    archive="${binary}-${version}-x86_64-unknown-linux-gnu.tar.gz"
    tar -C "${1:-target/debug}" -czf "dist/native/$archive" "$binary"
    (cd dist/native && sha256sum "$archive" \
      > "checksum-${version}-x86_64-unknown-linux-gnu-${binary}.sha256")
  done
}

# Extracts both native binaries into the directory $1.
native_archive() {
  [[ -n "${CI:-}${TRELLIS_TEST_STAGED:-}" ]] || pack_native
  local binary archive
  for binary in trellis trellis-server; do
    archive="dist/native/${binary}-$(native_version)-x86_64-unknown-linux-gnu.tar.gz"
    [[ -s "$archive" ]] || { echo "missing native archive $archive" >&2; exit 1; }
    [[ -z "${1:-}" ]] || tar -xzf "$archive" -C "$1"
  done
}

# Runs every step even when an earlier one fails, so each failure reports.
each() {
  local status=0 step
  for step in "$@"; do
    echo "+ $step"
    eval "$step" || status=1
  done
  return "$status"
}

job_lint() {
  # Prettier honors nested .gitignore files too, so local build
  # output a package ignores is not checked.
  local ignores
  ignores="--ignore-path .gitignore$(find ts/packages ts/tools -name .gitignore \
    -not -path '*/node_modules/*' -printf ' --ignore-path %p')"
  each \
    "cargo fmt --manifest-path Cargo.toml --all --check" \
    "cargo fmt --manifest-path crates/protocol-wasm/node/Cargo.toml --check" \
    "cargo deny check" \
    "cargo deny --manifest-path crates/protocol-wasm/node/Cargo.toml --config deny.toml check" \
    "npm exec -- prettier $ignores --check ts/packages ts/tools" \
    "node docs/scripts/build_llms_full.ts --check"
}

job_clippy() {
  # Locally, other jobs build concurrently; a separate target directory keeps
  # this lint from holding their Cargo lock.
  [[ -z "${TRELLIS_TEST_STAGED:-}" ]] || export CARGO_TARGET_DIR="$root/target/clippy"
  cargo clippy --locked --manifest-path crates/protocol-wasm/node/Cargo.toml -- -D warnings
  # The native benchmark depends on the SDK restored by this job.
  cargo metadata --locked --manifest-path benchmarks/runtime/native/Cargo.toml --format-version 1 > /dev/null
  cargo clippy --manifest-path Cargo.toml --workspace --all-targets \
    --features trellis-rs/event-store-sqlite,trellis-rs/event-store-postgres -- -D warnings
  for features in "" native-oauth device telemetry-otlp; do
    cargo clippy --manifest-path Cargo.toml -p trellis-rs --lib --no-default-features \
      --features "$features" -- -D warnings
  done
  # rustfmt silently leaves statements it cannot fit unformatted. xtask is
  # already compiled here, unlike in the uncached formatting job.
  cargo xtask rust-width
}

# The integration fixture helpers, the health_watch example and the testkit
# test binaries, built into target/debug for the jobs that run them.
job_build_fixtures() (
  local work name executable live=
  local dest="${1:-$root/target/debug}"
  mkdir -p "$temp"
  work="$(mktemp -d "$temp/fixtures.XXXXXXXX")"
  trap 'rm -rf -- "$work"' EXIT
  CARGO_TARGET_DIR="$root/target" cargo build --bins --example health_watch --message-format=json-render-diagnostics \
    --manifest-path integration/fixtures/runtime/Cargo.toml \
    --config "patch.crates-io.trellis-rs.path=\"$root/crates/trellis\"" \
    --config "patch.crates-io.trellis-protocol.path=\"$root/crates/protocol\"" \
    --config "patch.crates-io.trellis-models.path=\"$root/crates/models\"" > "$work/runtime.json"
  # Parse before copying. A failing process substitution would leave the
  # loop successful even when Cargo's output was truncated.
  jq -r 'select(.executable != null and .target.kind == ["bin"]) | .executable' \
    "$work/runtime.json" > "$work/bins"
  [[ -s "$work/bins" ]] || { echo "no runtime fixtures built" >&2; exit 1; }
  if [[ -n "${1:-}" ]]; then
    mkdir -p "$dest/fixtures" "$dest/examples"
    while IFS= read -r executable; do
      cp "$executable" "$dest/fixtures/"
    done < "$work/bins"
    executable="$(jq -r 'select(.executable != null and .target.kind == ["example"] and .target.name == "health_watch") | .executable' "$work/runtime.json")"
    cp "$executable" "$dest/examples/health_watch"
  fi
  CARGO_TARGET_DIR="$root/target" cargo test --no-run \
    --manifest-path integration/fixtures/testkit/Cargo.toml \
    --config "patch.crates-io.trellis-protocol.path=\"$root/crates/protocol\"" \
    --config "patch.crates-io.trellis-models.path=\"$root/crates/models\"" \
    --config "patch.crates-io.trellis-rs.path=\"$root/crates/trellis\"" \
    --config "patch.crates-io.trellis-testkit.path=\"$root/crates/trellis-testkit\"" \
    --tests \
    --message-format=json > "$work/testkit.json"
  jq -r 'select(.executable != null and .target.kind[0] == "test") |
    [.target.name, .executable] | @tsv' "$work/testkit.json" > "$work/tests"
  mkdir -p "$dest/testkit-tests"
  while IFS=$'\t' read -r name executable; do
    if [[ "$name" == live ]]; then
      live="$executable"
    else
      cp "$executable" "$dest/testkit-tests/$name"
    fi
  done < "$work/tests"
  [[ -x "$live" ]] || {
    echo "failed to locate the testkit live test binary" >&2
    exit 1
  }
  cp "$live" "$dest/trellis-testkit-live"
)

# CI installs the current stable Rust; another local compiler can pass lints
# that CI rejects, or the reverse. This warns rather than fails: the repository
# supports current stable, and a local toolchain may lag it.
rust_toolchain_warning() {
  local stable local_version
  stable="$(curl -fsS --max-time 10 https://static.rust-lang.org/dist/channel-rust-stable.toml \
    2>/dev/null | sed -n '/^\[pkg\.rust\]/,/^version/s/^version = "\([0-9.]*\).*/\1/p')" || true
  local_version="$(rustc --version | cut -d ' ' -f 2)"
  if [[ -z "$stable" ]]; then
    echo "warning: could not resolve the current stable Rust that CI uses; this run uses rustc $local_version" >&2
  elif [[ "$stable" != "$local_version" ]]; then
    echo "warning: CI uses Rust $stable (current stable) but this run uses rustc $local_version, so lints can differ." >&2
    echo "warning: rerun with: RUSTUP_TOOLCHAIN=$stable bash scripts/check.sh quick" >&2
    echo "warning: (install it with: rustup toolchain install $stable --target wasm32-unknown-unknown)" >&2
  fi
}

# CI's fast checking jobs, after the same preparation CI's install job runs.
# Each job runs as its own process and reports even when an earlier one fails.
job_quick() {
  rust_toolchain_warning
  echo "+ cargo xtask install && npm run browser:embedded"
  cargo xtask install
  npm run browser:embedded
  local job status=0 results=()
  for job in lint clippy typescript-checks build-fixtures; do
    echo "== $job"
    if bash "$root/scripts/check.sh" "$job"; then
      results+=("pass  $job")
    else
      status=1
      results+=("FAIL  $job")
    fi
  done
  printf '%s\n' "${results[@]}"
  rust_toolchain_warning
  return "$status"
}

ensure_test_postgres() {
  if [[ -n "${TRELLIS_TEST_POSTGRES_DIR:-}" && -x "${TRELLIS_TEST_POSTGRES_DIR}/bin/postgres" ]]; then
    return 0
  fi
  local pg_version pg_dir
  pg_version="$(jq -r '.default_version' crates/local-postgres/postgres-binaries.json)"
  pg_dir="${HOME}/.cache/trellis/postgres/${pg_version}"
  [[ -x "$pg_dir/bin/postgres" ]] || bash scripts/acquire-test-postgres.sh --dest "$pg_dir" --version "$pg_version"
  export TRELLIS_TEST_POSTGRES_DIR="$pg_dir"
}

job_rust() {
  ensure_test_postgres
  bash scripts/run-rust-tests.sh "$@"
}

job_typescript_checks() {
  build_packages
  each \
    "npm run check --workspace @oatscenter/trellis" \
    "npm run check --workspace @oatscenter/trellis-testkit" \
    "npm run check:benchmarks" \
    "npm run check:integration" \
    "npm run check --workspace @trellis/console" \
    "npm run check --workspace @trellis/oauth-portal"
}

# Integration files, plus the packages' own suites.
job_typescript_tests() {
  ensure_test_postgres
  build_packages
  bash scripts/run-sdk-tests.sh
  bash scripts/run-ts-integration.sh "$@"
}

job_testkit_tests() {
  ensure_test_postgres
  bash scripts/run-testkit-tests.sh "$@"
}

# 0.105.4 assigns a random connection ID. Its SDK verifies that ID on both
# servers, while a 0.106 client requires the signed challenge-derived ID.
# Compile today's migration scenarios with the last random-ID client. The
# servers and CLIs still come from the releases selected by the testkit.
job_build_upgrade_clients() (
  local dest="${1:-$root/target/debug/testkit-tests}" work name executable
  local revision=bff4d6aa40b12e262dc023e39f074256fe70b050 # v0.105.4
  mkdir -p "$temp" "$dest/previous"
  work="$(mktemp -d "$temp/upgrade-client.XXXXXXXX")"
  trap 'rm -rf "$work"' EXIT
  # The archived built-in contracts crate embeds CARGO_MANIFEST_DIR. Extract
  # with fresh mtimes so Cargo never reuses a path to a deleted client tree.
  git archive "$revision" | tar -xmf - -C "$work"
  cp integration/fixtures/testkit/tests/{upgrade,installation_move,service_move}.rs "$work/integration/fixtures/testkit/tests/"
  cp integration/fixtures/testkit/tests/support/previous_release.rs "$work/integration/fixtures/testkit/tests/support/"
  (
    cd "$work"
    export CARGO_TARGET_DIR="$root/target"
    cargo run --locked --manifest-path xtask/Cargo.toml -- install --skip-protocol-wasm
    cargo test --no-run --locked --manifest-path integration/fixtures/testkit/Cargo.toml \
      --config .cargo/publication.toml --test upgrade --test installation_move --test service_move \
      --message-format=json-render-diagnostics > "$work/clients.json"
  )
  # The archived generator shares the build cache. Leave this checkout's
  # xtask executable in place for subsequent release commands.
  CARGO_TARGET_DIR="$root/target" cargo build --locked -p xtask
  jq -r 'select(.executable != null and .target.kind[0] == "test") |
    [.target.name, .executable] | @tsv' "$work/clients.json" > "$work/tests"
  while IFS=$'\t' read -r name executable; do
    cp "$executable" "$dest/previous/$name"
  done < "$work/tests"
)

# Starts the candidate server on an installation the previous published release
# made, and moves an installation to fresh installations of the candidate with
# `trellis-server export` and `import`. When the previous release is a stable
# release, an installation also moves from it to the candidate, and a service
# with `trellis svc export` and `import`; a release candidate imports only its
# own exports, so until then those moves print that they do not run. CI passes
# the producer-built server, CLI,
# NATS and test binaries; elsewhere the server and CLI are built here and the
# tests as the build-fixtures job builds them. The tests list releases through
# the GitHub API; GITHUB_TOKEN lifts its rate limit.
job_upgrade() {
  local tests="${TRELLIS_TESTKIT_TESTS_DIR:-$root/target/debug/testkit-tests}"
  if [[ -z "${CI:-}${TRELLIS_TEST_STAGED:-}" ]]; then
    cargo build -p trellis-cli --bin trellis -p trellis-server --bin trellis-server
    job_build_fixtures
    job_build_upgrade_clients "$tests"
  fi
  local nats_version nats_bin
  nats_version="$(jq -r '.["nats-server"].version' crates/local-nats/nats-binaries.json)"
  nats_bin="${TRELLIS_TEST_NATS_BIN:-$root/target/test-nats/$nats_version/nats-server}"
  [[ -x "$nats_bin" ]] || bash scripts/acquire-test-nats.sh --dest "$(dirname "$nats_bin")"
  export TRELLIS_TEST_NATS_BIN="$nats_bin"
  ensure_test_postgres
  export TRELLIS_TEST_SERVER_BIN="${TRELLIS_TEST_SERVER_BIN:-$root/target/debug/trellis-server}"
  export TRELLIS_TEST_CLI_BIN="${TRELLIS_TEST_CLI_BIN:-$root/target/debug/trellis}"
  export TRELLIS_TEST_CACHE_DIR="${TRELLIS_TEST_CACHE_DIR:-$temp/trellis-testkit-cache}"
  mkdir -p -m 700 "$TRELLIS_TEST_CACHE_DIR"
  # Keep the restart and same-version import on the candidate SDK.
  printf '%s\n' upgrade installation_move |
    xargs -P 2 -I '{}' env "$tests/{}" --test-threads=2 \
      the_build_restarts_on_its_own_installation_with_everything_working \
      an_installation_moves_to_the_same_release_without_setup "$@"
  printf '%s\n' upgrade installation_move service_move |
    xargs -P 2 -I '{}' env "$tests/previous/{}" --test-threads=2 previous_release "$@"
}

job_demos() {
  build_packages
  node ts/tools/package_build/demo_consumers.ts
  bash scripts/release-ts-dry-run.sh
  # Exercise the optional Node binding with independent Ed25519 signatures
  # and a retained authority lease. The regular SDK job uses WASM.
  node ts/packages/trellis-verifier/npm/compile.js
  TRELLIS_VERIFIER=native TRELLIS_LIVE_SIGNER=native node --test \
    ts/packages/trellis/auth/{message_digests,authority}_test.ts \
    ts/packages/trellis-verifier/signing_test.ts
  local demo
  for demo in service device; do
    (
      # Both source trees stay independent and Cargo fingerprints their paths.
      # Reuse registry dependencies across locked and fresh consumer builds.
      export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target/demo-consumers}"
      cd "demos/rust/$demo"
      PATH="$(dirname "${TRELLIS_TEST_CLI_BIN:-$root/target/debug/trellis}"):$PATH" trellis generate
      cargo check --locked --config "$root/.cargo/publication.toml"
      # The generated crate builds from a copy outside this repository, with no
      # Trellis CLI or API cache, as a consumer would.
      mkdir -p "$temp"
      consumer="$(mktemp -d "$temp/demo-consumer.XXXXXX")"
      trap 'rm -rf "$consumer"' EXIT
      cp -R Cargo.toml src trellis "$consumer/"
      export PATH="$(dirname "$(rustup which cargo)"):/usr/bin:/bin"
      export TRELLIS_CACHE="$consumer/empty-api-cache"
      cd "$consumer"
      cargo check --config "$root/.cargo/publication.toml"
    )
  done
}

job_examples() {
  ensure_test_postgres
  build_packages
  TRELLIS_TEST_SERVER_BIN="${TRELLIS_TEST_SERVER_BIN:-$root/target/debug/trellis-server}" \
    node ts/tools/package_build/orders_example.ts
}

job_browser() {
  ensure_test_postgres
  bash scripts/run-browser-tests.sh "$@"
}

# Each public crate's Rust API must fit its version bump against the latest
# stable release on crates.io; a release candidate is never the baseline.
job_rust_packages() {
  local crate baseline
  for crate in trellis-protocol trellis-models trellis-rs trellis-testkit; do
    baseline="$(curl -fsSL -A "trellis-check (https://github.com/oats-center/trellis)" \
      "https://crates.io/api/v1/crates/$crate/versions" |
      jq -r '[.versions[] | select(.yanked | not) | .num | select(contains("-") | not)][0] // empty')"
    if [[ -z "$baseline" ]]; then
      echo "$crate has no stable release to compare against"
      continue
    fi
    cargo semver-checks check-release -p "$crate" --baseline-version "$baseline"
  done

  cargo package --manifest-path Cargo.toml --allow-dirty --locked --no-verify \
    -p trellis-protocol -p trellis-models -p trellis-rs -p trellis-testkit \
    --config .cargo/publication.toml
  # The dry-run deletes each old archive before checking the new package,
  # but its registry dependencies can be reused across runs.
  bash scripts/prepare-rust-publication.sh target/package target/publication \
    trellis-protocol trellis-models trellis-rs trellis-testkit
  rm -rf dist/rust-packages
  mkdir -p dist/rust-packages
  # Exactly the versions just packaged; target/package keeps earlier ones.
  cargo metadata --format-version 1 --no-deps |
    jq -r '.packages[] | select(.name | IN("trellis-protocol", "trellis-models",
      "trellis-rs", "trellis-testkit")) | "target/package/\(.name)-\(.version).crate"' |
    xargs cp -t dist/rust-packages/
}

# Use the same xtask that compared the archives, staged by the install job
# in CI or built during local package verification.
job_rust_testkit_bundle() {
  ensure_test_postgres
  local output="${1:-$temp/rust-testkit-bundle.tar.gz}" bundle
  mkdir -p "$temp"
  bundle="$temp/testkit-bundle"
  rm -rf "$bundle"
  mkdir -p "$bundle/packages" "$bundle/nats" "$bundle/postgres" "$bundle/native" "$bundle/consumer"
  cp dist/rust-packages/*.crate "$bundle/packages/"
  native_archive "$bundle/native"
  cp -RL "$TRELLIS_TEST_POSTGRES_DIR/." "$bundle/postgres/"
  cp -R integration/fixtures/testkit/package-consumer \
    integration/fixtures/testkit/tests integration/fixtures/testkit/crates "$bundle/consumer/"
  cp -R integration/fixtures/compiler-portable "$bundle/consumer/compiler-project"
  bash scripts/acquire-test-nats.sh --dest "$bundle/nats"
  cp scripts/verify-rust-test-package.sh "$bundle/"
  target/debug/xtask release stage-testkit-bundle \
    --bundle "$bundle" \
    --output "$output" \
    --source-sha "${GITHUB_SHA:-$(git rev-parse HEAD)}" \
    --target "$(rustc -vV | sed -n 's/^host: //p')" \
    --version "$(native_version)"
  rm -rf "$bundle"
}

job_rust_testkit() {
  local output="${1:-$temp/rust-testkit-bundle.tar.gz}"
  job_rust_packages
  job_rust_testkit_bundle "$output"
  # CI verifies the bundle in a separate job that has no checkout.
  [[ -n "${CI:-}" ]] || job_rust_testkit_consumer "$output"
}

job_rust_testkit_consumer() {
  local archive="${1:?bundle archive}" bundle consumer_tmp
  mkdir -p "$temp" "${XDG_CACHE_HOME:-$HOME/.cache}"
  bundle="$(mktemp -d "$temp/testkit-consumer.XXXXXX")"
  consumer_tmp="$(mktemp -d "${XDG_CACHE_HOME:-$HOME/.cache}/trellis-testkit-consumer.XXXXXX")"
  tar -xzf "$archive" -C "$bundle" --no-same-owner
  TMPDIR="$consumer_tmp" bash "$bundle/verify-rust-test-package.sh" --bundle "$bundle"
  rm -rf "$bundle" "$consumer_tmp"
}

job_typescript_testkit() {
  ensure_test_postgres
  # CI installs exactly the tarballs the demos job packed and uploaded.
  local packages
  if [[ -n "${CI:-}" ]]; then
    packages=(dist/npm/oatscenter-trellis-testkit-*.tgz dist/npm/oatscenter-result-*.tgz
      dist/npm/oatscenter-trellis-[0-9]*.tgz)
  else
    build_packages
    packages=(ts/packages/trellis-testkit/npm ts/packages/result/npm ts/packages/trellis/npm)
  fi
  # Outside the repository, which concurrent image builds copy as their context.
  local runtime
  mkdir -p "$temp"
  runtime="$(mktemp -d "$temp/testkit-runtime.XXXXXX")"
  native_archive "$runtime"
  TRELLIS_TEST_CLI_BIN="$runtime/trellis" TRELLIS_TEST_SERVER_BIN="$runtime/trellis-server" \
    node ts/tools/verify_testkit_package.ts "${packages[@]}"
}

# Builds the runtime and Console images and smoke-tests the runtime image
# beside a NATS container. CI builds the images with its Buildx actions and runs only the
# smoke (`images --smoke-only`); locally Docker or Podman builds them.
job_images() {
  local engine
  engine="$(command -v docker || command -v podman || true)"
  [[ -n "$engine" ]] || { echo "images needs docker or podman" >&2; exit 1; }
  if [[ "${1:-}" != "--smoke-only" ]]; then
    # Exercise the same bookworm development binaries as ordinary CI.
    local goarch
    case "$(uname -m)" in x86_64) goarch=amd64 ;; aarch64 | arm64) goarch=arm64 ;; *) goarch="$(uname -m)" ;; esac
    mkdir -p "$temp"
    rm -rf "$temp/release" "dist/native/$goarch"
    "$engine" build --file crates/runtime/Containerfile.build \
      --build-arg BUILD_PROFILE=dev --build-arg CARGO_INCREMENTAL=1 \
      --output "type=local,dest=$temp/release" .
    mkdir -p "dist/native/$goarch"
    cp "$temp/release/trellis" "$temp/release/trellis-server" "dist/native/$goarch/"
    "$engine" build --file web/Containerfile --tag trellis-console-check:local .
    "$engine" build --file crates/runtime/Containerfile.release --tag trellis-smoke:test .
    "$engine" image rm trellis-console-check:local >/dev/null
  fi
  CONTAINER_CLI="$engine" bash scripts/smoke-trellis-image.sh --image trellis-smoke:test
}

job_prepare_tests() {
  local staged="${1:-$root/target/check-bin}"
  cargo build -p trellis-cli --bin trellis -p trellis-server --bin trellis-server
  job_build_fixtures "$staged"
  if [[ "${2:-}" == --all ]]; then job_build_upgrade_clients "$staged/testkit-tests"; fi
  TRELLIS_TEST_EVENTS_BIN="$staged/fixtures/events" TRELLIS_TEST_STAGED=1 TRELLIS_TEST_BUILD_ONLY=1 bash scripts/run-rust-tests.sh
}

run_job() {
  local job="$1"
  shift
  local function="job_${job//-/_}"
  declare -F "$function" >/dev/null || { echo "unknown pipeline job: $job" >&2; exit 2; }
  "$function" "$@"
}

if [[ $# -gt 0 && "$1" != "--all" ]]; then
  run_job "$@"
  exit
fi

# Local run: every job, built once and run concurrently.
jobs=("${fast_jobs[@]}")
all="${1:-}"
[[ "$all" != "--all" ]] || jobs+=("${heavy_jobs[@]}")
logs="$root/target/test-logs"
# Start from empty logs so a failed run never shows an earlier run's results.
rm -rf "$logs"
mkdir -p "$logs"
started=$SECONDS
if [[ -z "${TRELLIS_TEST_SKIP_PREPARE:-}" ]]; then
  echo "preparing generated contracts, embedded UIs and npm packages"
  {
    cargo xtask install && npm run browser:embedded && npm run build:packages
  } > "$logs/prepare.log" 2>&1 \
    || { echo "preparation failed; see $logs/prepare.log" >&2; exit 1; }
fi
echo "building executables and test binaries"
staged="$root/target/check-bin"
rm -rf "$staged"
mkdir -p "$staged/examples"
bash "$root/scripts/check.sh" prepare-tests "$staged" "$all" > "$logs/build.log" 2>&1 \
  || { echo "build failed; see $logs/build.log" >&2; exit 1; }
# The jobs run copies, as CI jobs run the producer's executables: the rust job
# still builds into target/debug and re-links what it finds stale there.
cp target/debug/trellis target/debug/trellis-server "$staged/"
export TRELLIS_TEST_CLI_BIN="$staged/trellis" TRELLIS_TEST_SERVER_BIN="$staged/trellis-server"
export TRELLIS_TEST_EVENTS_BIN="$staged/fixtures/events" TRELLIS_TEST_FIXTURE_BIN_DIR="$staged/fixtures"
export TRELLIS_TESTKIT_LIVE_BIN="$staged/trellis-testkit-live" TRELLIS_TESTKIT_TESTS_DIR="$staged/testkit-tests"
export TRELLIS_TEST_HEALTH_WATCH_BIN="$staged/examples/health_watch"
[[ "$all" != "--all" ]] || pack_native "$staged"
echo "built in $(( SECONDS - started ))s; running ${jobs[*]} concurrently"

# Concurrent local suites share a host. Nested consumer builds and Chromium
# also start workers of their own. Standalone jobs keep their usual parallelism.
jobs_per_suite=$(( ($(nproc) + 7) / 8 ))
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-$jobs_per_suite}"
export NEXTEST_TEST_THREADS="${NEXTEST_TEST_THREADS:-$jobs_per_suite}"
export TRELLIS_BROWSER_CONCURRENCY="${TRELLIS_BROWSER_CONCURRENCY:-$jobs_per_suite}"
integration_jobs="${TRELLIS_TEST_CONCURRENCY:-$(( ($(nproc) + 3) / 4 ))}"
export TRELLIS_TEST_CONCURRENCY="${TRELLIS_TEST_CONCURRENCY:-$jobs_per_suite}"
# Live integration spends much of its wall time waiting for broker events and
# authorization lifetimes. Give it more slots than CPU-heavy SDK and Rust jobs.
export TRELLIS_INTEGRATION_CONCURRENCY="${TRELLIS_INTEGRATION_CONCURRENCY:-$integration_jobs}"

declare -A pid
for job in "${jobs[@]}"; do
  TRELLIS_TEST_STAGED=1 bash "$root/scripts/check.sh" "$job" > "$logs/$job.log" 2>&1 &
  pid[$job]=$!
done
trap 'kill "${pid[@]}" 2>/dev/null || true' INT TERM

status=0
for job in "${jobs[@]}"; do
  if wait "${pid[$job]}"; then
    echo "pass  $job"
  else
    status=1
    echo "FAIL  $job (see $logs/$job.log)"
  fi
done
echo "finished in $(( SECONDS - started ))s"
exit "$status"
