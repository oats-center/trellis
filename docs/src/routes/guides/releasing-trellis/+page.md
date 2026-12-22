---
title: "Releasing Trellis"
description: "Cut a Trellis release with the Rust xtask release tooling, changelog checks, verification, tagging, and publish flow."
---

This guide walks through cutting a Trellis release from the repo: changelog prep, Rust xtask release tooling, the GitHub release gate, CI-created tagging, and publication.

This guide owns Trellis testing and release practice. Rust `xtask release ...` commands are the current release tooling.

## What you need

- push access to the repository
- [Node](https://nodejs.org) 24 and npm 11+
- a Rust toolchain (`rustup`)
- [`cargo-deny`](https://github.com/EmbarkStudios/cargo-deny) (`cargo install --locked cargo-deny`), which `npm test` runs
- Docker or Podman only if you want to locally verify image builds; the live
  integration gate runs NATS as a managed binary and needs no container runtime

## Feature testing policy

Every feature, bug fix, or refactor must explicitly ask which live integration
coverage proves it. Trellis runtime-observable behavior belongs in live
TypeScript and Rust integration tests.

Default to adding or updating integration tests when a change affects:

- public Trellis HTTP or RPC APIs
- NATS subjects, auth-callout, proofs, or transport permissions
- contracts, generated SDKs, manifests, or permission derivation
- service bootstrap, device activation, participant installation, or authorization policy mutation
- jobs, operations, events, live observations, state, resources, or transfer behavior
- Rust/TypeScript cross-runtime behavior

Unit tests are the exception. Keep them only for code that is not Trellis runtime
behavior: pure parser, codec, canonicalization, crypto vector, schema pointer,
error serialization, package/export/import, generated artifact, CLI planning, or
tiny UI helper checks. Do not use fake NATS, fake Hono, fake storage, fake
runtime, fake auth, or fake generated-client workflows to prove Trellis behavior.
Use real SQLite component tests for deterministic transaction invariants; do not
add synthetic failure controls to the runtime for tests.

Before pushing, run every suite the pipeline runs:

```sh
npm test
```

After generation, the Pipeline builds the npm packages once in parallel
with the native binaries. Type checks, demos and examples restore those outputs. The demo job packs the verified
build for publication. The fixture producer stages executables from the current
Cargo invocation in a private directory.

The pipeline and local `npm test` use the same suite runners. CI runs SDK package tests with the TypeScript checks and starts live integration as soon as the executable fixtures arrive. Local `npm test` runs all these suites on one host. It
builds once (contract artifacts, the embedded Console and Portal, npm packages,
and every executable the jobs launch), copies the executables to
`target/check-bin` so no job runs a binary that the Rust tests' own Cargo build
may re-link in `target/debug`, then runs formatting, Rust lint
(`clippy`), Rust tests (`rust`: every workspace test, live ones included),
TypeScript checks (`typescript-checks`), TypeScript tests (`typescript-tests`:
the packages' own suites and the integration files), Rust testkit tests
(`testkit-tests`), the demo and documented-example consumers, and the browser
tests concurrently, logging each to `target/test-logs/`. Standalone jobs use the runner's
parallelism. In the combined local run on a 32-core host, SDK and browser suites each run four files at a time. Live TypeScript integration runs eight files at a time because many wait for broker events or authorization expiry. Nextest runs four tests and
each Cargo build uses four jobs. These defaults scale with the available cores.
Set `TRELLIS_INTEGRATION_CONCURRENCY` for just the live TypeScript files. Set `TRELLIS_TEST_CONCURRENCY`, `TRELLIS_BROWSER_CONCURRENCY`,
`NEXTEST_TEST_THREADS` or `CARGO_BUILD_JOBS` to override them. Local
and ordinary CI runs use development builds. Release candidates run the same acceptance suites against their optimized release binaries.

`npm test -- --all` adds the slower packaging and container-image jobs: the Rust
testkit crate bundle and its artifact-only consumer, the npm testkit package,
the upgrade from the previous release, and the runtime and Console images with the runtime image's smoke test beside
a NATS container (Docker or Podman). To run one job, use `scripts/check.sh <job>`.

For a long-lived checkout, inspect `target/debug/incremental`,
`target/debug/deps` and any separate consumer targets before reclaiming space.
Wait for active builds and test runs to finish. Start with stale incremental
outputs. Keep staged executables until the suites using them finish.

For the pipeline's fast checks alone, run:

```sh
bash scripts/check.sh quick
```

It runs `cargo xtask install` and `npm run browser:embedded`, as the pipeline's
install job does, then the same jobs the pipeline runs, one after another:
`lint` (rustfmt, cargo deny, Prettier over `ts/packages` and `ts/tools`, and the
`llms-full.txt` check), `clippy` (the workspace and every `trellis-rs` feature
set, plus the width check), `typescript-checks` (the SDK, testkit, benchmark,
integration, Console and Portal type checks) and `build-fixtures` (the
integration fixture and testkit test binaries). Every job reports even when an
earlier one fails, and a failure fails the run. The pipeline lints with the
current stable Rust. When the local `rustc` is a different version, the run
prints a warning naming the `RUSTUP_TOOLCHAIN=<version>` to rerun with, because
another compiler's lints can disagree with CI's. The warning does not fail the
run.

While iterating, run the focused checks that match the files touched. Build the server/CLI and set their paths as described in `integration/README.md`. Each live test owns its real runtime lifecycle:

```sh
cargo test --manifest-path Cargo.toml -p trellis-rs --test integration -- --test-threads=1
npm run test:integration
```

Cargo and Node discover executable tests directly. Hidden skips and separate
test registries are forbidden.

The Rust workspace also executes real Node and Chromium OAuth consumers and a
real upstream Dex provider. Install the npm workspace and Playwright Chromium,
then run the whole catalog with:

```sh
scripts/run-rust-tests.sh
```

It downloads the pinned NATS server and Dex release
(`scripts/acquire-test-dex.sh`), locally builds the CLI, server, and
Events fixture, and sets every test executable variable. The pipeline stages the same
executables once and runs the same script; tests never rebuild them.

If the full integration suites cannot be run, record the reason and the last focused checks that did run.

### Targeted integration loops

Executable Rust and Node tests are the integration catalog.

For focused local debugging, run the smallest matching Rust test or Node test file directly:

```sh
cargo test --manifest-path Cargo.toml -p trellis-rs --test integration
npm run test:integration -- --test-name-pattern='generated runtime workflows' ts/integration/runtime_test.ts
```

Run both suites before accepting changes to transport or runtime behavior:

```sh
cargo test --manifest-path Cargo.toml -p trellis-rs --test integration -- --test-threads=1
npm run test:integration
```

For focused Rust diagnostics, pass a native test-filter substring to Cargo.

### Testing in a git worktree

A git worktree has no `node_modules` of its own, so Node and TypeScript would find the main checkout's install and load its `@oatscenter/*` packages instead of the worktree's `ts/packages/*`. The test runners in `scripts/`, `scripts/check.sh` jobs that use the packages, `npm run browser:embedded` (and with it `cargo xtask install`) and `npm run check:integration` first run `node ts/tools/link_checkout_modules.ts`. In a worktree without its own install, it fills the worktree's `node_modules` with links: each workspace package points at the worktree's own directory, and each third-party module points at the main checkout's install. A checkout that npm installed itself, such as the main checkout or CI, is left unchanged. Run `npm ci` in the main checkout first. A branch that changes `package-lock.json` needs its own `npm ci` in the worktree.

## Formatting policy

Formatting is part of the normal implementation loop, not just release verification. After editing source, docs, styles, generated-artifact inputs, or workflow files, format the changed files before running type checks and tests.

Use targeted formatting for the files changed by the task:

```sh
npm exec -- prettier --write <changed ts/js/svelte/json/md/css/svg files>
cargo fmt --manifest-path Cargo.toml --package <crate>
rustfmt --edition 2021 <changed .rs files>
```

`xtask` belongs to the Rust workspace. Check its authored source with:

```sh
cargo fmt --manifest-path Cargo.toml --package xtask --check
```

Generated implementations are disposable build artifacts, not committed source or
formatter inputs. Built-in Rust bindings are generated in Cargo `OUT_DIR` from the
shared native IDL build-input crate. Run `cargo xtask install` for project-local
SDKs before consumption. Check authored Rust with:

```sh
cargo fmt --manifest-path Cargo.toml --all --check
```

If a full formatter check reports unrelated pre-existing drift, keep the task patch scoped and report that drift separately unless the cleanup is explicitly part of the task.

## Release model

Trellis has one release tag for the whole repo, for example `vX.Y.Z` or `vX.Y.Z-rc.1`.

That single tag drives:

- GitHub release assets
- npm package publication
- Rust crate publication
- OCI image publication

JavaScript packages are published to npm only.

Release-managed TypeScript packages and Rust crates use one checked-in base version. Stable releases usually bump that checked-in base version. Prerelease tags use a suffix such as `-rc.1`; they normally keep the checked-in base version unchanged.

The `Pipeline` workflow runs the same Rust release tooling used locally:

- `release prepare --tag <tag>` rewrites publishable versions for the tagged build
- `release check-metadata` checks release metadata before expensive verification
- `release check-published` refuses a packaged crate whose version crates.io already has with different contents
- `release write-notes` extracts the matching `CHANGELOG.md` section for GitHub release notes

After changing versions, run `cargo xtask install --update`. It regenerates the
benchmark SDK before refreshing `benchmarks/runtime/native/Cargo.lock`. Commit
the updated standalone Cargo locks with the release.
Verify the benchmark with Performance's ordinary command:
`cargo build --release --locked --manifest-path benchmarks/runtime/native/Cargo.toml --target-dir target`.
Performance consumes that frozen lock; it does not repair it during execution.

The normal release path is a `release/vX.Y.Z` or `release/vX.Y.Z-rc.1` branch marker. Release preparation (the version rewrite and the `CHANGELOG.md` section) is committed to the candidate before it is verified: `release prepare --tag` is run and committed, so the pipeline verifies exactly what ships. `Pipeline` is the one workflow. It runs on manual dispatch, on pull requests, and on `release/v*` pushes; builds the runtime once per architecture and reuses it for live, browser, console, and demo tests; builds the CLI and server archives and assembles and smokes the images; packages the Rust and npm packages; runs the artifact-only package consumer; and reports through one acceptance gate. Formatting, lint/type checks, library tests, generation before consumption, and live integration are part of that graph. On a `release/v*` push the publish jobs follow the acceptance gate in the same run: they publish that run's verified artifacts (crates, npm, canonical APIs, images) without rebuilding the product, and publishing the GitHub release last creates an unsigned lightweight release tag on the verified commit. If verification fails, nothing is published, no tag is created, and the same version can be retried. The workflow file keeps the name `release.yml` because crates.io and npm trusted publishing name it.

Generation and integration fixture compilation use the general pool so both can progress while the native build workers are busy. Their Cargo targets live outside the checkout and survive cleanup by other jobs. The x86-64 runtime container build uses the `trellis-build` pool. Rust lint uses `trellis-lint` on the TypeScript host. A separate `trellis-rust` runner compiles workspace tests after generation and runs them once the CLI, server and fixtures arrive. Both Rust jobs keep the same incremental Cargo target outside the checkout, including when a different job has cleaned the prepared source tree. The TypeScript integration suite runs across three GitHub-hosted runners and the browser suite across two. Node partitions the same file lists used locally. The pinned Playwright installer runs under Node 24 because extraction stalls with Node 26. The tests still use Node 26. On trusted runs, `trellis-ts` builds the npm packages and the demo consumers use a free build worker after the native build finishes.

Type checks start as soon as the npm packages are ready. The Rust packaging job checks semver and dry-runs publication alongside the native build. Package verification and bundle assembly use the xtask executable built during generation. Once both are ready, the bundle job combines the exact verified crates with that run's native archives. A separate job consumes the bundle with no checkout.

The container builds the CLI and server with Cargo's development profile on ordinary runs. Release branches use stripped binaries with Cargo's standard release optimizations. The protocol WASM keeps full LTO and one code generation unit. Each native build uploads its Cargo timing report. Compare warm runs after a runtime edit and an SDK edit, including queue time, native build time, Rust compilation and execution, artifact sizes and elapsed time to acceptance. Batch related commits into one push when a single verification result covers them.

Pull requests whose head branch lives outside this repository (forks) run every job on GitHub-hosted runners, so their code never runs on the self-hosted machines. That is the trust boundary for the persistent caches: the self-hosted `target/` directories, `TRELLIS_CI_TARGET_ROOT`, the Docker build cache `build` uses for the release executables, the Playwright browsers and the installed Cargo tools are written only by code from people with write access (pushes, manual runs, and pull requests from this repository's own branches), and release runs read them. A fork's GitHub-hosted jobs use the Actions cache, whose entries GitHub scopes to the pull request, so `main` and release runs never restore them. Keep anything that runs code no writer has reviewed (a bot opening pull requests from a branch of this repository, for example) on GitHub-hosted runners too. Image builds and publication run on GitHub-hosted runners, which download faster. Each runner keeps its own `target/` unless its environment sets `TRELLIS_CI_TARGET_ROOT` (for example in the runner's `.env` file) to a directory every runner on that host can write. Runners in separate containers need that directory mounted into each container at the same path; then each compile job links `target/` to `$TRELLIS_CI_TARGET_ROOT/<job>`, so a host warms once for all its runners, and Cargo's lock serializes two runners building the same job at once. These directories grow over time; delete them to reclaim disk.

The `Deploy Site to GitHub Pages` workflow deploys on every push to `main`. The Pipeline's `docs` job checks and builds the same site (`npm run check` and `npm run build` in the `@trellis/docs` workspace) on every push and on each pull request that touches `docs/`, `design/` or the root npm manifests. A pull request that changes only Markdown, design docs or `docs/static/` skips the build and test graph; site code under `docs/src` (Svelte, TypeScript, configuration) runs the whole graph. The site root shows the newest stable release and `/current/` shows `main`; until the first stable release exists, the root shows the newest prerelease. After a release publishes, `publish-docs` starts that workflow so the root moves to the new release; it does so for stable releases, and for prereleases only while no stable release exists. The workflow installs each worktree's locked APIs from source before building the released and current guide and Console sites.

The npm publish set is:

- `@oatscenter/result`
- `@oatscenter/trellis-verifier` (optional Node package containing locked Rust sources)
- `@oatscenter/trellis`
- `@oatscenter/trellis-testkit`
- `@oatscenter/trellis-svelte`

The pipeline builds and smoke-tests the npm packages before the acceptance
gate. `scripts/release-ts-dry-run.sh` (in the `demos` job) packs each package
into `dist/npm`, records every tarball's sha512 integrity in
`dist/npm/packages.json`, and runs npm's publication dry-run on those exact
tarballs. The package metadata, including the `repository.url` that npm's
provenance check compares, is final when the package is built. Publication
uploads the same tarballs after checking their integrity, without packing or
editing them. The `typescript-testkit-package` job installs the packed testkit,
SDK and result tarballs into an empty Node project on Node 24 and on Node 26
(the oldest and newest majors the packages' engines accept; the rest of the
pipeline runs on 26), loads every entrypoint of each installed package, and
runs the testkit against the pipeline's CLI and server. The testkits carry no binary pins: by default they
download the latest Trellis release.

Publication never verifies again: a version that passed the acceptance gate
publishes in full, so a publish step cannot be blocked by a second round of
tests.

The published Rust crate set is:

- `trellis-protocol`
- `trellis-models`
- `trellis-rs`
- `trellis-testkit`

Publication follows this dependency order, waiting for each crate's actual
version to enter the index before publishing its consumers. The SDK packages
always take the release's version. `trellis-protocol`, `trellis-models` and the
built-in contracts keep their version until their contents change: `release
prepare` compares each with what was published and moves a changed one to the
release's version, along with everything that depends on it (see
[Component versions](#component-versions)). The pipeline runs
`cargo-semver-checks` for each public crate against its latest stable crates.io
release, never against an earlier prerelease of the same line: an
`0.100.0-rc.N` must be a semver-valid successor of the latest stable release.
Server/compiler/bootstrap implementation crates are private and non-publishable.

`publish-crates` restores `check-generated` from the same run. Pipeline
preparation and publication use the same `.cargo/publication.toml` source overrides;
published production dependencies retain their registry version requirements.
The SDK's workspace-only testkit development dependency is path-only and is
omitted from its published manifest. The shared
`scripts/prepare-rust-publication.sh` explicitly packages each crate into a fresh
archive, compares every accepted file's contents and permissions (including
frozen models/bindings and the lockfile), and runs Cargo's publication dry-run
with build verification enabled. The dry run reuses compiled dependencies across checks. The independent
bundle consumer starts with a fresh project and builds from the verified packages. Publication packages
each unpublished crate from the checkout again and requires every one to carry
exactly the files of its verified archive (`cargo xtask release compare-crate`)
before the first upload. It then uploads each with `cargo publish --no-verify`,
which packages the same checkout the same way; the acceptance gate already
verified the same commit's packages, so publishing compiles nothing. `cargo
xtask release check-published` runs before and after the uploads, so every
crate version crates.io holds afterwards matches the verified archive.

`release prepare` also rewrites the external testkit fixture manifests under
`integration/fixtures/testkit` so its generated application package carries the
prepared version. The pipeline builds a verification
bundle (the four public Rust crates, verified CLI/server/NATS executables, and the
fixture) and runs
`scripts/verify-rust-test-package.sh` with no repository checkout, patching only
the extracted staged artifacts. The live consumer runs with an empty `PATH` and
explicit verified executable paths, proving that no source checkout, installed
Trellis tools, or private server/compiler Cargo dependencies are needed.
Before a first upload a maintainer must confirm each new crate name is available
and owned by the publisher;
after publication, repeat the fixture smoke against the real crates.io versions
with no patch entries.

Crates.io trusted publishing requires an initial token-authenticated upload for
each new crate name. To register a new name before publishing its actual release,
use local Cargo credentials to publish a separate `0.0.0` bootstrap package with
no public API or dependencies. Do not relabel the actual model bundle or SDK as
this bootstrap package. Then configure the crate's trusted publisher for
`oats-center/trellis`, workflow `release.yml`, with no environment. The ordinary
release workflow remains OIDC-only and publishes the accepted release package at
its real version after the acceptance gate passes.

### Schema baselines and public format versions

All five independent runtime SQLite schemas start at `V1`, and all public
formats, wire protocols, encrypted containers, `trellis.lock`, signed tokens,
and generated SDK ABIs start at version `1` (`1`, `v1`, `V1`) for the first
release (`0.100.0`). Any change to these public format or version numbers
requires careful human review and explicit human approval.

Before the first release, each independently migrated schema has a single `V1`
initialization migration. Schema changes edit that baseline in place and use
fresh development and test databases; do not append migrations to carry an
earlier pre-release database forward, and older pre-release schema revisions are
unsupported. The migration runners, history/checksum validation, checks, and
baseline files are retained infrastructure, and ordinary restarts of a database
created from the current baseline keep their data without reapplying schema.

At the first release (`0.100.0`), freeze every shipped `V1` baseline and `v1`
format. After that release, all schema, storage, export/backup, and format
changes must be automatically migrated forward and remain backwards compatible
unless breaking compatibility is explicitly approved by the human: SQL changes
add ordered migrations (`V2`, `V3`, ...) instead of editing a shipped baseline,
and format changes convert earlier shipped formats automatically.

### Upgrades from the previous release

A stable release always upgrades an installation an earlier stable release
made. Only between release candidates may a build refuse an installation, and
then it changes nothing. A baseline edited since the installation was made is
refused at startup with a message that names both releases, for example:

```text
Trellis 0.100.0-rc.55 can't upgrade the installation's platform database, made by
Trellis 0.100.0-rc.54: its schema migration V1__platform_init differs from this
release's. Start it with Trellis 0.100.0-rc.54, or create a new installation
```

An incompatible change to a built-in API is refused the same way. The
operator then starts the earlier release again, and it serves the installation
as before.

The Pipeline's `upgrade` job checks this rule on every candidate, before the
acceptance gate. It runs `integration/fixtures/testkit/tests/upgrade.rs` with
the candidate server from the `build` job and the test binary from
`build-fixtures`. The test downloads the newest published release no newer than
the candidate, which is the release the candidate upgrades; for a stable
candidate that is the newest such stable release when there is one. It reads
every page of the GitHub release listing to find it, and checks the download
against its published checksum. Through public APIs it creates a user who
signs in through a role, a service with a setting, a secret and a webhook
endpoint, KV and store data, a finished job, and an event its durable consumer
missed. It stops that server and starts the candidate on the same state
directory and NATS store.

- When both releases are stable, the candidate must start, and the user signs
  in, the service connects with its setting and secret, the webhook endpoint
  delivers, the KV and store data read back, the missed event arrives, and the
  finished job is still listed.
- When either is a release candidate, the candidate may refuse instead. The
  refusal must name both releases, every database table must hold the same
  rows as before, and the earlier release must start again and pass the same
  checks. A candidate that starts must pass them too.

The phase follows the two versions' semver prerelease parts, so the stable
rule applies from the first stable release on without a change to the test.
The test's second case restarts the candidate on an installation it made
itself and runs the same checks, so the stable checks run on every candidate.

The same job proves that exports move. An installation of the candidate
exports itself, and fresh installations of the candidate import it with
nothing left out: users, roles, apps, services, devices and State. When the
previous release is a stable release, an installation it exports and a
service bundle it exports, its role with it, import into the candidate too,
each installation running its own release's `trellis` CLI, downloaded beside
its server. A release candidate imports only its own exports, so while the
previous release is a release candidate these two moves don't run, and each
prints a line that says so in the job's output. An export never moves to an
earlier release, so no test runs one backwards.

The 0.105.4 server assigns random connection IDs. The 0.106 SDK requires
the ID derived from the broker challenge and cannot sign in to that server.
The fixture build compiles the cross-release scenarios from this checkout
against the pinned 0.105.4 client, which can verify both servers. The
same-release restart and import use the candidate SDK. Both sets run against
the real binaries. When the stable baseline moves to 0.106, retire the
separate client build and use the candidate SDK for both sets again.

Local upgrade checks need the `v0.105.4` commit. In a shallow checkout, run
`git fetch origin tag v0.105.4` first.

To run the tests locally, run `bash scripts/check.sh upgrade`. It builds
`trellis-server`, `trellis` and the test binaries, then runs the tests as the
Pipeline does; `npm test -- --all` includes them.

## 1. Pick the release

The core TypeScript workspace and embedded browser applications share
the root `package-lock.json` and npm workspaces. Demos and external
consumer fixtures keep independent locks because they exercise separate
application/consumer boundaries. Run repository TypeScript commands with their
ordinary npm commands. Published npm runtime
dependency ranges are selected from the root `package.json`, not copied into packaging
scripts; build-only imports are not published as runtime dependencies.

The workspace installs that shared lock with `npm ci` during normal builds and tests,
so concurrent commands cannot replace each other's resolution snapshots. For a
deliberate dependency update, run `npm install` from the repository root and then
verify the updated lock using `npm ci` and the normal checks.

Rust dependencies follow `deny.toml`, which `cargo deny check` enforces in Lint:
one version of each crate, permissive licenses, crates.io only, no open
advisories, and ring as the only TLS crypto provider. A dependency that holds an
older version of a crate Trellis also uses needs a `skip` entry naming it; when
that dependency catches up, `cargo deny` reports the skip as unused and it
should go. Before moving a dependency to a new major version, check that it
doesn't bring a second copy of something already in the tree; when it does, stay
on the version the rest of the tree shares, unless the newer one fixes an
advisory.
OpenTelemetry uses the matched 2.11/0.222 release family; advancing the family also
requires verifying the Rust OTLP collector interoperability tests, which consume
the installed exporter's protobuf decoder.

Identify the previous release tag and choose the next version. For the first
OATS Center release (`0.100.0-rc.1`), there is no prior tag in the new
repository: use the upstream Qlever `main` merge-base commit as `--since`
when checking the initial changelog.

Set variables for the release you are cutting:

```sh
PREVIOUS_TAG=vX.Y.Z
RELEASE_VERSION=X.Y.Z
RELEASE_TAG="v$RELEASE_VERSION"
```

For a prerelease, include the suffix in `RELEASE_VERSION`:

```sh
PREVIOUS_TAG=vX.Y.Z
RELEASE_VERSION=X.Y.Z-rc.1
RELEASE_TAG="v$RELEASE_VERSION"
```

Examples only:

- stable: previous `vX.Y.Z`, new version `X.Y.Z`, tag `vX.Y.Z`
- prerelease: checked-in base `X.Y.Z`, prerelease version `X.Y.Z-rc.1`, tag `vX.Y.Z-rc.1`

Use stable version numbers without the `v` prefix when passing `--version`, `--from`, or `--to`. Use tag names with the `v` prefix when passing `--since` or `--tag`.

### Component versions

Nobody picks the protocol, models or contracts versions. `release prepare`
decides, and prints what it decided:

- The protocol and models crates are packaged and compared file by file with
  the crate crates.io has for their current version. Cargo's VCS record and
  the packaged `Cargo.lock` don't count; they never reach a dependent.
- The built-in contracts (their `trellis.toml`, `trellis.lock` and `.trellis`
  sources) are compared with the release tag `v<version>` that published their
  current version. Without that tag locally (fetch tags first), they count as
  changed.
- The models are generated from the contracts and depend on the protocol, so
  they move whenever either does.

A changed component takes the release's version. An unchanged one keeps its
version and is not republished. The models comparison uses the generated files
on disk, so run `cargo xtask install` first.

Registries never replace a published version and publication skips a version
that already exists, so a changed component left at its old version would
silently never reach anyone. As a backstop, the Pipeline's release metadata job
runs `cargo xtask release check-published` on the verified crates before any
publish job starts, and fails the run if a crate version crates.io already has
differs from what it would publish. `trellis publish` refuses a contracts
version that already exists with different content, and it runs before any
crate is published.

`cargo-semver-checks` in the pipeline confirms the Rust public API against the
latest stable release. A model snapshot change that alters generated Rust types
is breaking for the clients bound to them, so a stable release carrying one
needs an incompatible bump (`0.MINOR` before 1.0, `MAJOR` after):

```sh
cargo semver-checks check-release -p <crate> --baseline-version <latest-stable>
```

## 2. Update the changelog

`CHANGELOG.md` is the source of truth for both the repo changelog and the GitHub release body.

Review the commits and the actual code changes since the previous release before
finalizing the changelog:

```sh
/usr/bin/git log --oneline "$PREVIOUS_TAG..HEAD"
/usr/bin/git diff --stat "$PREVIOUS_TAG..HEAD"
/usr/bin/git diff "$PREVIOUS_TAG..HEAD"
```

For exact path-limited release evidence, use direct Git. Do not rely on
condensed wrapper output for evidence that must be copied into release notes,
approvals, or audit records:

```sh
/usr/bin/git diff -- <paths>
git diff -- <paths>
```

Use the code review, not just the commit subjects, to verify the changelog is
functionally complete and correct. It should cover user-visible changes,
migration concerns, fixed user-visible bugs, and notable operational details
without becoming a raw commit dump. Generated-file-only churn does not need its
own entry, but generated artifacts should point back to a covered source or
contract change.

Write entries under `## [Unreleased]`, in Keep a Changelog subsections
(`Added`, `Changed`, `Deprecated`, `Removed`, `Fixed`, `Security`).
`release prepare --tag vX` releases them: it moves them into a new
`## [X] - YYYY-MM-DD` section dated today (UTC) and leaves an empty
`## [Unreleased]`. When `## [X]` already exists, as for a held release, it puts
the Unreleased entries ahead of that section's own in each subsection and moves
its date to today. It keeps the subsection order and writes the file as
prettier formats it. With nothing under Unreleased and no `## [X]` section,
it stops before changing any version. Review the moved entries before
committing.

## 3. Bump checked-in base versions

First verify that release-managed versions are currently consistent:

```sh
cargo run --manifest-path xtask/Cargo.toml -- release check-versions
```

For a new stable base release, bump release-managed TypeScript and Rust manifests together:

```sh
CURRENT_BASE_VERSION=<current-base-version>
NEXT_BASE_VERSION=<next-base-version>
cargo run --manifest-path xtask/Cargo.toml -- release bump --from "$CURRENT_BASE_VERSION" --to "$NEXT_BASE_VERSION"
cargo xtask install --update
cargo run --manifest-path xtask/Cargo.toml -- release check-versions
```

`release bump` updates release-managed `package.json`, `Cargo.toml`, and Trellis-owned `trellis.toml` manifests, and the workspace packages' versions and internal dependency specs in the root `package-lock.json`, while preserving file layout. `release prepare` moves the same files, and `release check-versions` reports a lockfile entry that disagrees. `cargo xtask install --update` refreshes their dependent IDL locks and generated SDKs. App and demo manifests that intentionally use `0.0.0` are skipped. For prereleases, run `release prepare --tag` and commit the RC versions and the `CHANGELOG.md` section it writes to the candidate, so the pipeline builds and verifies the exact release versions.

Do not run `release bump` just to add a prerelease suffix like `-rc.1`. Prerelease suffixes are handled from the tag by `release prepare` in the publish workflow.

## 4. Verify release metadata

Check that the changelog has the release section and review files changed since the previous tag:

```sh
cargo run --manifest-path xtask/Cargo.toml -- release changelog-check --version "$RELEASE_VERSION" --since "$PREVIOUS_TAG"
```

Run the release metadata verification:

```sh
cargo run --manifest-path xtask/Cargo.toml -- release check-metadata --version "$RELEASE_VERSION" --since "$PREVIOUS_TAG"
```

You can preview the GitHub release notes before pushing the release marker:

```sh
tmpdir=$(mktemp -d)
cargo run --manifest-path xtask/Cargo.toml -- release write-notes --tag "$RELEASE_TAG" --output "$tmpdir/release-notes.md"
less "$tmpdir/release-notes.md"
```

## 5. Confirm correctness and package locally

`Pipeline` is the single authoritative verification workflow: it builds the
runtime, the CLI and server archives and the images; packages the Rust and
npm packages; runs the artifact-only package consumer; and runs formatting,
lint/type, generation, and full live-integration suites behind one acceptance
gate. On a release branch, publication follows in the same run from the same
artifacts; nothing is rebuilt.

Keep the release commit limited to the release preparation listed below. If it
changes product behavior, return that change to `main`, obtain a new successful
pipeline run, and rebuild the release commit from that base.

For focused package confidence before pushing the release marker, install once
and run the same package-specific checks the pipeline uses:

```sh
cargo xtask install
cargo run --manifest-path xtask/Cargo.toml -- protocol-wasm
cargo package --manifest-path Cargo.toml --workspace --allow-dirty \
  --exclude trellis-bootstrap \
  --exclude trellis-local-nats --exclude trellis-jobs-runtime \
  --exclude trellis-events-runtime --exclude trellis-testkit \
  --exclude trellis-protocol-wasm --exclude trellis-codegen-ts \
  --exclude trellis-codegen-rust \
  --exclude trellis-cli --exclude trellis-runtime
npm run build:packages
npm run test:packages
bash scripts/release-ts-dry-run.sh
```

Rust uses the current stable toolchain only. New workspace members must inherit
`[lints] workspace = true`; the pipeline enforces that policy.

For focused local Node loops after one repository install, use package commands instead of rerunning installation before every slice:

```sh
cargo xtask install
npm test --workspace @oatscenter/result
npm test --workspace @oatscenter/trellis
npm test --workspace @oatscenter/trellis-svelte
npm test --workspace @oatscenter/trellis-testkit
npm test --workspace @trellis/console
npm run build:packages
npm run test:packages
```

The package commands are the non-integration Node checks. Keep
TypeScript client-library integration coverage in `npm run test:integration`
so live integration tests (which run NATS as a managed
binary) run only in the intended integration suite.

Also run repository installation when contracts, generated SDKs, runtime surfaces, or release packaging can be affected:

```sh
cargo xtask install
```

If the guide site changed, also run:

```sh
npm run check --workspace @trellis/docs
```

If packaging changed, add the relevant package or image smoke checks before committing. For example:

```sh
cargo run --manifest-path xtask/Cargo.toml -- build --workspace --release
npm run build:packages
bash scripts/release-ts-dry-run.sh
# Release assembly packages already-verified executables: stage them first and
# use the assembly-only recipe.
goarch="$(case "$(rustc -vV | sed -n 's/^host: //p')" in x86_64-unknown-linux-gnu) echo amd64;; aarch64-unknown-linux-gnu) echo arm64;; *) echo unknown;; esac)"
mkdir -p "dist/native/${goarch}"
cp target/release/trellis target/release/trellis-server "dist/native/${goarch}/"
docker build -f crates/runtime/Containerfile.release .
docker build -f web/Containerfile .

# The default `crates/runtime/Containerfile` builds the product from source
# instead, so a clean checkout needs no prior native build:
# docker build -f crates/runtime/Containerfile .
```

If the full integration suites cannot be run, record why and list the focused checks that did run.

## 6. Review the release commit

Make sure the release commit includes only the intended release preparation, typically:

- `CHANGELOG.md`
- release-managed version bumps for a stable release
- generated artifacts refreshed by `cargo xtask install`, if applicable
- docs, release tooling, or workflow fixes that must ship with the release

Then commit the release preparation:

```sh
git status
/usr/bin/git diff -- CHANGELOG.md Cargo.toml crates xtask ts web demos integration docs .github/workflows
git add CHANGELOG.md Cargo.toml crates xtask ts web demos integration docs .github/workflows
git commit -m "Prepare $RELEASE_TAG release"
```

Adjust the files and commit message to match what actually changed.

## 7. Push the release marker

Push the release commit to the matching release branch. The branch name is the release marker and must be `release/$RELEASE_TAG`:

```sh
git push origin HEAD:refs/heads/release/$RELEASE_TAG
```

For example, `RELEASE_TAG=v0.100.0-rc.1` pushes `release/v0.100.0-rc.1`.

Wait for the release run's **Acceptance gate** to succeed, then push that same commit to `main`. A push to `main` does not start another Pipeline. To verify a ref without publishing, use `gh workflow run release.yml --ref main -f runtime_profile=release` or `cargo xtask release pretag-check --tag "$RELEASE_TAG" --ref main`. The latter watches the run returned by GitHub. The tag identifies the intended release, while the selected ref supplies the source and versions.

```sh
git push origin HEAD:main
```

The release builds its `xtask` helper once on Ubuntu and reuses it for metadata and crate publication. The pipeline's `release-metadata` job fails if the final release tag already exists. If verification fails, fix the release commit and push the release branch again; the version is not consumed because no tag has been created.

After the acceptance gate passes, the same run publishes in gated stages. A
version stays invisible until every component is available: the GitHub release
is a draft until the end, the release tag appears only when it is published,
and the `rc` and `latest` channels move last.

- `release-metadata` derives the tag from the `release/v*` branch, rejects an existing tag, validates release metadata, writes the release notes, and runs `check-published`; it runs alongside verification
- the `build` job compiles the Linux x86-64 runtime executables once in a `rust:bookworm` container (matching the runtime image base); the same executables run every live, browser and demo job and become the `trellis` and `trellis-server` release archives, one per binary with its own checksum. `build-arm64` runs the same container build on a native arm64 runner for the arm64 archives, which no job tests; macOS archives are not built. `verify-images` assembles the linux/amd64 and linux/arm64 OCI archives from the prebuilt executables without compiling Trellis, records each archive's image index digest, and smokes the amd64 image natively. The smoke checks the baked nats-server version against `crates/local-nats/nats-binaries.json`, starts the image as its non-root user with a read-only config and writable state volume (`trellis-server --system all --local-nats=/usr/local/bin/nats-server`), waits for runtime readiness, stops it gracefully, and asserts no startup or write errors
- `publish-apis` publishes the canonical APIs to GHCR
- `draft-release` refuses if the release branch moved, then creates a draft GitHub release targeting the verified commit and uploads the CLI and server archives and their checksums
- `publish-crates` publishes the crates as described above
- `publish-images` pushes each verified image archive, digest preserved, under the version's own tags (`$RELEASE_TAG` and `sha-<commit>`) and requires the registry to report the recorded digest
- `publish-npm` publishes the verified tarballs once the crates and images are published
- `publish-release` points the `rc` and `latest` image tags at the verified digests (unless a newer release has already pushed its versioned images, so retrying an older release never moves them back, even after a newer release failed partway; releases promote one at a time, so two can't interleave), then publishes the draft release, which creates the tag on the verified commit and, for a stable release, marks it latest
- `publish-docs` deploys the docs site when the release is `latest`

npm trusted publishing authorizes `npm publish` but not `npm dist-tag`, so an
npm package receives its dist-tag as it publishes; that is why npm publishes
after the crates and images. `latest` follows the newest prerelease until the
first stable release exists: until then npm packages publish under the `latest`
dist-tag and images receive `latest` as well as `rc`. After a stable release,
prereleases publish under the npm `rc` dist-tag and the `rc` image tag, and
`latest` moves only with stable releases.

### Resuming a partly published release

A registry publish is not atomic across registries. If a publish job fails, fix
the cause and use "Re-run failed jobs" on the same run. Don't push a new commit
to the release branch to retry publication: the new run would verify and try
to publish different bytes under the same version. Before it uploads anything,
every publish step compares what is already published with this run's verified
artifact:

- GitHub release: an existing asset must match the verified file byte for byte; missing assets are uploaded. A draft that targets another commit stops the run; delete that draft to release this commit.
- Canonical APIs: `trellis publish` pushes the built-in `trellis` package, which has no workspace, to `ghcr.io/oats-center/trellis`; it skips a version GHCR holds with the same package and distribution digests and refuses one with different content. The CLI of the same release carries that package byte for byte and uses it for `trellis` dependencies it satisfies, so projects need not download it.
- Crates: `check-published` compares every crate version crates.io holds with the verified archive and fails on any difference; matching versions are skipped.
- Images: a version tag that already exists must point at the recorded digest.
- npm: each tarball's sha512 must equal the integrity recorded at verification, and a version the registry holds must report that integrity; matching versions are skipped. Nothing uploads unless every package passes.

A mismatch means the registry holds bytes this run did not verify, usually from
an earlier run of a different commit. Registries never replace a version, so
release a new version instead.

## 8. Verify the published release

Check that the GitHub release body matches the intended changelog section and that the expected artifacts were attached.

Then verify the downstream publishes you care about:

- npm packages have the expected version and dist-tag
- crates.io shows the expected crate versions
- GHCR images have the expected tags such as `$RELEASE_TAG`, `latest`, or `rc`, all at the digest `verify-images` recorded
- the CLI and server archive checksums are present and match the published artifacts

## 9. Prepare for the next cycle

After publication, keep the `release/$RELEASE_TAG` branch. It remains the
durable base for hotfixes against that released line.

After a release, `CHANGELOG.md` already has an empty `Unreleased` section for the next cycle.

If you want checked-in base versions to immediately move to the next line, do that in a separate follow-up change:

```sh
OLD_BASE_VERSION=<released-base-version>
NEW_BASE_VERSION=<next-base-version>
cargo run --manifest-path xtask/Cargo.toml -- release bump --from "$OLD_BASE_VERSION" --to "$NEW_BASE_VERSION"
cargo xtask install --update
cargo run --manifest-path xtask/Cargo.toml -- release check-versions
```
