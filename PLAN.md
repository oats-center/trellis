# Trellis `0.100+` Review, Benchmarking & Implementation Plan

**Initial baseline reviewed:** `1c962755efc1dc95e90658cc10f0d7b325a22eee` (`ci/pipeline-and-local-test-speed`, post `v0.100.0-rc.56`)
**Current shipped release:** `v0.102.0` (`3e57b38da`, `2026-12-05`)

---

## 1. Settled Architectural Decisions & Scope Guardrails

1. **`0.100.0` Is the First Stable Release (Shipped):**
   - `0.100.0` is the compatibility anchor where Trellis froze its 5 SQL initialization baselines (`V1`), signed wire envelopes, built-in `trellis.*@v1` contract surfaces, upgrade compatibility, and `trellis svc export` bundle backward compatibility.
   - Work is organized across:
     - **Phase 1 (`Chunks 0–4`, shipped in `v0.100.0`):** Compatibility-freeze blockers plus P1 security, data-loss, leak, and UI correctness fixes.
     - **Phase 2 (`Chunks 5–7`, shipped in `v0.101.0` + fixes in `v0.101.1`–`v0.101.3`):** Codegen tree-shaking, WASM state-machine consolidation, backend/driver seam preparation, persistent audit, online key rotation, bounded retention, CLI/Console operator parity, and file-based `NativeOAuthCustody`.
     - **Phase 3 (`Chunks 8–9`, shipped in `v0.102.0`):** Splitting the remaining TS/Portal monoliths (`core.ts`, `session.ts`, `portal/src/App.svelte`) and implementing **Native IDL `schedule` on `job`**.
     - **Phase 4 (`Chunks 10–11`, shipped in `v0.102.0`):** Console & Portal UX overhaul, first-class Tenants foundation, per-instance settings UX, and permission-gated Resource Inspector.
     - **Deferred Horizon (Keep Deferred For Now):** Actual PostgreSQL and S3 backend implementations, alternative KV/broker drivers, and remaining platform multipliers (`GitOps`, OCI mirrors, workspace/deployment-scoped admin capabilities, MCP).
2. **OS Keychain Custody Boundary (Settled):**
   - **OS keychain stays in the `trellis` CLI and out of the SDKs.**
   - Rust and TypeScript SDKs provide the hardened owner-only file-based `NativeOAuthCustody` implementation shipped in `v0.101.0` (and apps that want custom OS keychain/vault storage can implement `NativeOAuthCustody` directly).
3. **Future Storage & Cloud Direction (Keep Deferred):**
   - Near-future backends remain **PostgreSQL** (`tokio-postgres` + `deadpool-postgres` + `tokio-postgres-rustls`) and **S3-compatible object storage** (for `store` and large transfers), built on the Chunk 6 repository/driver seams when prioritized later.
4. **Performance & Competitiveness Mandate:**
   - Every chunk touching a hot path, background loop, crypto/WASM boundary, storage path, or build/codegen pipeline **must run matched `--release` before/after benchmarks**.
   - Trellis does not need to beat unauthenticated plaintext HTTP at microbenchmarks, **but it must stay competitive with security-equivalent baselines (`--http-tls` mTLS + per-request Ed25519 request signing on Axum/Node)** given the "for free" features Trellis provides (two-layer Ed25519 session authority + revocation, schema validation, capability gates, retries/DLQ, live credit flow, correlation/OTLP).

---

## 2. Mandatory Benchmarking & Verification Protocol (For Implementing Agents)

Every work chunk must follow `AGENTS.md` ("Functional Verification Only" — real infrastructure, zero test-support shims, code-based error assertions, `bash scripts/check.sh quick`, and `cargo xtask install` whenever contracts/codegen/WASM change) **plus** the benchmark gates below:

### 2.1 Standard Benchmark Commands (Release Binaries Only)

Always build producer artifacts once with `--release` and compare on the same idle host/cgroups:

```sh
# 1. Build release runtime & benchmark producer binaries once
cargo xtask install
npm run browser:embedded
cargo build --release -p trellis-server -p trellis-cli
cargo build --release --locked --manifest-path benchmarks/runtime/native/Cargo.toml --target-dir target
npm run bench:runtime:browser:build

# 2. Full repeated runtime suite & matched before/after comparison
npm run bench:runtime:suite -- \
  --server=target/release/trellis-server \
  --cli=target/release/trellis \
  --rust-bin=target/release/trellis-performance \
  --browser-bundle=benchmarks/runtime/browser.bundle.js \
  --output=/tmp/trellis-perf-candidate \
  --compare=/tmp/trellis-perf-baseline

# 3. Focused lanes (run the lane(s) matching the touched subsystem)
npm run bench:codecs -- --output=/tmp/trellis-codecs-candidate.json
node tools/perf/transfer.ts --output=/tmp/trellis-transfer-candidate --samples=3 --warmups=1
npm run bench:runtime -- --lane=rust --rust-bin=target/release/trellis-performance --http-tls --output=/tmp/trellis-rust-tls
npm run bench:runtime -- --lane=lifecycle --output=/tmp/trellis-lifecycle
```

### 2.2 Metrics That Define "Competitive"

1. **Latency & Loaded Responsiveness:** RPC p50/p95 vs `--http-tls` Axum/Node; Live first-frame p50/p95 under concurrent 8 MiB / 128 MiB upload+download (`50 ms` probes); cold connect & saved-session resume-to-first-RPC (`rust/first-process-resume-first-rpc` and `tools/perf/connect.ts`).
2. **Throughput & CPU Cost:** CPU core-seconds per GiB transferred (`transfer.ts`), fixed-arrival-rate RPC throughput (`--arrival-rate=1000 --max-outstanding=128` with 0 drops), and codec microseconds/op (`bench:codecs`).
3. **Idle & Background Amplification:** Broker control-plane requests/sec when idle (target: `0/sec` idle KV `get`s and `$JS.API.STREAM.INFO` calls), RSS/PSS across 1 -> 500 sessions, and linear WASM heap retention.
4. **Build & Type-Check Velocity:** Consumer `cargo check`, `tsc --noEmit`, `.rlib`/`.d.ts` byte size, and incremental `cargo build -p trellis-server` wall time.

---

## 3. Work Chunk Roadmap & Dependencies

```mermaid
flowchart TD
  subgraph Phase1["Phase 1: Pre-0.100.0 Stable Release Candidates"]
    C0["Chunk 0: Perf Harness & Build Freshness"]
    C1["Chunk 1: 0.100.0 Freeze-Boundary Decoupling"]
    C2["Chunk 2: P1 Rust Security, Bundle & Runtime Fixes"]
    C3["Chunk 3: P1 TS SDK Bugs, Polling & Leak Fixes"]
    C4["Chunk 4: P1 Console, Portal & Docs Fixes"]
    C0 --> C1
    C0 --> C2
    C0 --> C3
    C0 --> C4
  end

  subgraph Phase2["Phase 2: Shipped in v0.101.0–v0.101.3"]
    C5["Chunk 5: Codegen Tree-Shaking & IDL Ergonomics"]
    C6["Chunk 6: WASM Consolidation & Postgres/S3 Seams"]
    C7["Chunk 7: Audit, CLI/UI Parity, Key Rotation & Retention"]
    C1 --> C5
    C2 --> C6
    C3 --> C6
    C5 --> C6
    C2 --> C7
    C4 --> C7
  end

  subgraph Phase3["Phase 3 & 4: Shipped in v0.102.0"]
    C8["Chunk 8: Remaining TS & Portal Monolith Splits"]
    C9["Chunk 9: Native IDL schedule on job"]
    C10["Chunk 10: Console & Portal UX Overhaul"]
    C11["Chunk 11: Tenants, Per-Instance Settings & Resource Inspector"]
    C6 --> C8
    C7 --> C9
    C8 --> C10
    C10 --> C11
  end
```

---

## 4. Phase 1 — Pre-`0.100.0` Stable Release Work Chunks

### Chunk 0: Performance Harness Restoration, CI & Build Freshness

_Why first: Commit `1c962755e` switched non-`release/v*` Pipeline runs to `RUNTIME_PROFILE=dev`, which broke `performance.yml`'s ability to benchmark `--release` server binaries prior to pushing a release branch, and left a stale embedded-Console gap on contract/WASM edits._

- [x] **Restore `--release` benchmarking in CI (`performance.yml` + `release.yml`)**:
  - Add a `workflow_dispatch` input (e.g., `runtime_profile: dev | release`, defaulting to `dev`) in `.github/workflows/release.yml:27` and record the built profile inside `check-runtime-binaries`.
  - Update `.github/workflows/performance.yml:38-45` to verify and record the runtime profile in the benchmark summary (refusing `dev`-profile server binaries unless explicitly requested).
- [ ] **Capture the `0.100` `--release` baseline suite**:
  - Captured `bench:codecs` (`/tmp/trellis-0100-baseline-codecs.json`) and `--release` `bench:runtime` smoke baseline (`/tmp/trellis-0100-baseline-smoke`); full multi-repeat `bench:runtime:suite` and `tools/perf/transfer.ts` remain to run on an idle host (`npm run bench:runtime:suite -- --server=target/release/trellis-server --cli=target/release/trellis --rust-bin=target/release/trellis-performance --browser-bundle=benchmarks/runtime/browser.bundle.js --output=/tmp/trellis-0100-baseline-suite`).
- [x] **Fix embedded Console/Portal build freshness & stop false `trellis-runtime` recompiles**:
  - `ts/tools/embedded_fingerprint.ts:146-180` & `crates/runtime/build.rs:66-148`: Include digests of gitignored generated inputs (`web/trellis`, `ts/packages/trellis/internal_sdk/generated`, `ts/packages/trellis/auth/protocol_wasm`) in the freshness record checked by `crates/runtime/build.rs` so contract/WASM edits cannot embed a stale Console (guarding optional nonexistent paths like `web/trellis`); emit `cargo:rerun-if-changed` for `generated/portal` in `PROFILE=release` as well and assert Portal assets are non-empty in release builds.
  - `crates/runtime/build.rs:50-53, 133-138`: Stop watching gitignored `ts/packages/*/npm/` and `.svelte-kit/` build output directories, and only write `OUT_DIR/web_assets.rs` when its bytes differ from the existing file.
- [x] **Targeted CI, harness & test-runner fixes**:
  - `.github/workflows/release.yml:496-520`: Add BuildKit GitHub Actions caching (`--cache-from/--cache-to type=gha,scope=arm64-${RUNTIME_PROFILE}`) to `build-arm64`.
  - `.github/workflows/release.yml:287-291, 1040-1044`: Standardize the `$RUNNER_TOOL_CACHE` `target/` symlink fallback in `clippy` and `rust-testkit-package` (and remove unused host `target/` setup in `build`).
  - `scripts/run-rust-tests.sh:69-82`: Unset or restore `CARGO_BUILD_JOBS` before sequential `cargo test --workspace --doc` compilation.
  - `crates/runtime/src/platform/auth/tests/runtime_rotation.rs:88-94`: Fall back to `target/debug/trellis-server` when `TRELLIS_TEST_SERVER_BIN` is unset.
  - `benchmarks/runtime/run.ts:366-368`: Export `NODE_EXTRA_CA_CERTS` alongside `TRELLIS_CA_CERTIFICATE` so spawned Node benchmark workers trust the isolated testkit CA without `TRELLIS_ACCEPT_SELF_SIGNED=1`.
- **Verification & Benchmark Gate:** `bash scripts/check.sh quick`; confirm `npm run build:packages && cargo build -p trellis-server` does **0** Rust recompiles when Console assets are unchanged; archive initial `--release` `bench:runtime:suite` baseline.

---

### Chunk 1: `0.100.0` Freeze-Boundary Compatibility & Future-Backend Decoupling

_Why pre-`0.100.0`: Once `0.100.0` ships as the first stable release, SQL baselines, signed wire envelopes, built-in `v1` contracts, and `svc export` bundles carry forward-compatibility promises. Fixing these before tagging `0.100.0` avoids carrying legacy shims into Postgres + S3._

- [x] **Decouple `svc export` / `svc import` bundle format (`FORMAT = 1`) from raw JetStream snapshots**:
  - Replaced raw JetStream binary snapshots (`resources/<id>.snapshot`), JetStream `stream::Config` JSON (`resources.json`), and raw NATS job subjects (`jobs.jsonl`) in `crates/runtime/src/platform/auth/service_bundles.rs` with backend-neutral logical streams (`logical-kv-v1` `resources/<id>.kv`, `logical-store-v1` `resources/<id>.store`, and `logical-jobs-v1` `JobEventRecord` lines in `jobs.jsonl`), strict `#[serde(deny_unknown_fields)]`, streaming record + SHA-256 verification under `--check`, and local empty JetStream stream creation + TTL filtering + `created_json`/`loaded_json` resume tracking. Narrowed `crates/runtime/src/backup.rs` snapshot helpers to private, updated `AuthServiceBundleResource.messages` in `auth_types.trellis`, updated `crates/cli/tests/service_export.rs`, and updated `design/auth/service-export.md`, `docs/src/routes/guides/move-a-service/+page.md`, `docs/static/llms-core.txt`, and `docs/static/llms-full.txt`.
  - _Note:_ Services cannot declare `state` resources (`crates/idl/src/compile.rs:1694`), so service bundles carry only `kv`, `store`, and `job` data. `Deployments.Import` currently inherits the shared 512 MiB `TRANSFER_OPERATION_UPLOAD_MAX_BYTES` (`536_870_912`) Operation upload cap (`crates/protocol/src/transfer.rs:45`).
- [x] **Generalize NATS-coupled fields in `crates/protocol` signed envelopes**:
  - Renamed `audienceNatsAccount` (`audience_nats_account`) to `transportAudience` (`transport_audience`) across `crates/protocol` signed envelopes (`ProvisionedAdmission`, `AdmissionContext`, `OAuthAdmission`, `UnsignedSessionAuthority`, `SignedCatalogSnapshot`, `SignedProviderCertificate`, `SignedIssuerRotation`, `SignedSessionRevocation`, `IssuerMetadataRequest`, `SessionResponse`), `crates/protocol-wasm`, OAuth discovery metadata (`/.well-known/oauth-authorization-server`), `V1000__platform_init.sql` (`auth_issuer_rotations`), Rust/TS SDKs, tests, `integration/fixtures/protocol/message-digests/vectors.json`, and `design/auth/auth-protocol.md` (with transport-agnostic validation in `crates/protocol` and NATS `A...` checks kept at NATS discovery/callout boundaries).
  - Replaced `ephemeralNkey` (`ephemeral_nkey`) with tagged `transportPublicKey: TransportPublicKey` (`nkey-ed25519` | `ed25519` | `mtls`) on `ProvisionedAdmission` and `OAuthAdmission` (plus WASM/SDK verifiers and cross-scheme Rust + WASM interop coverage), while keeping logical authorization in `UnsignedSessionAuthority` separate from NATS `TransportAuthorizationV1`.
- [x] **Remove mandatory JetStream assumptions from built-in `v1` contracts & `TransferGrant`**:
  - Made `AuthRuntimeDiagnosticsResponse.{jetstream?,disk?}` optional in built-in `auth_types.trellis`, runtime `auth/diagnostics.rs`, CLI `doctor.rs`, Console diagnostics, `design/auth/auth-api.md`, and 13 `trellis.lock` files (`types.trellis` `HealthStorageResponse.jetstream` was already optional).
  - Switched public `ResourceRevision` across Rust and TypeScript `KV` and `State` handles (plus `WireStoredState::try_from` and browser `state_client.ts`) to opaque string tokens (`Arc<str>` / branded `string`), removing `Copy`/`Ord` assumptions.
  - Moved NATS transfer session coordinates under tagged `transport: TransferTransport::NatsStream` on `TransferSendGrant` and `TransferReceiveGrant` across `crates/protocol`, protocol WASM, Rust/TS SDKs and tests, and `design/core/files-transfer-patterns.md`.
- [x] **Fix wire-schema & declared-error envelope bugs**:
  - **RFC3339 offset timestamps** (`crates/idl/src/projection.rs:251-257`): Update the emitted JSON Schema `pattern` on `Primitive::Timestamp` to accept valid RFC3339 numeric offsets (`+HH:MM` / `-HH:MM`), matching `Timestamp::parse` (`crates/protocol/src/model.rs:83-102`), TS `codecs.timestamp` (`ts/packages/trellis/generated_support.ts:133-166`), and `design/core/type-system-patterns.md:15-16`.
  - **Reserve `SerializableErrorData` envelope keys** (`crates/idl/src/compile.rs`, `crates/codegen-ts/src/lib.rs:877`, `crates/codegen-rust/src/lib.rs:1091-1107`): Prevent declared error payload fields from colliding with `id`, `type`, `message`, `context`, and `traceId` so domain payloads can never overwrite `error_id`.
- [x] **Harden SQL baseline freeze, upgrade gate, downgrade refusal & `config.toml` strictness**:
  - **Drop dead table before baseline freeze**: Remove unused `events_consumer_samples` from `crates/events-runtime/src/storage/sqlite/V4000__events_init.sql:56-68` and `design/core/data-retention.md:305`.
  - **First stable `.0` upgrade gate** (`integration/fixtures/testkit/tests/upgrade.rs:527`): Change `let candidates = !release.pre.is_empty() || !previous.pre.is_empty();` so that once SQL baselines freeze in the final RC before `0.100.0`, the `0.100.0` release run requires the `Ok` forward-upgrade path rather than accepting startup refusal.
  - **Downgrade & lease-ordered migration protection** (`crates/runtime/src/storage/mod.rs:211-309`, `crates/runtime/src/supervisor.rs:907-926`): Partition `divergent_migration()` per thousand-band so an older binary refuses a database containing newer `V1001+` migrations (`applied > max_embedded_in_band`), use `backup.step(-1)` + `divergent_migration()` in `check_migrations()`, pre-validate built-in contract compatibility before committing SQL migrations, and run migrations inside lease ownership rather than before acquiring the owner lease.
  - **Strict `config.toml` deserialization** (`crates/runtime/src/config/mod.rs:30, 934, 1040, 1085, 1197, 1208, 1278, 1440, 1516, 1541`): Add `#[serde(deny_unknown_fields)]`, remove dead `"oauth_storage_key_file"` in `crates/runtime/src/platform/console.rs:189, 230, 257`, update stale `design/auth/auth-operations.md:7-23`, and delete unreferenced `deploy/nats/nats.conf.template`.
- **Verification & Benchmark Gate (Chunk 1 Complete):**
  - Offline checks passed: `cargo xtask install --update`, `npm run browser:embedded`, `cargo test -p trellis-runtime --lib backup` (6/6), `cargo test -p trellis-cli --test service_export` (5/5), `cargo fmt --check`, `cargo deny --offline check`, `node docs/scripts/build_llms_full.ts --check`, `prettier --check`, `scripts/check.sh clippy`, `scripts/check.sh typescript-checks`, and `scripts/check.sh build-fixtures` (`upgrade` skipped offline due to GitHub Releases network access; `benchmarks/runtime/native/src/raw.rs` TLS root trust fixed separately so `--lane=rust` runs end-to-end).
  - Logical bundle benchmark (`--release`, 10,000 KV entries + 15 × 32 MiB = 480 MiB store data, `bundleBytes = 505,278,482`): `trellis svc export` finished in **5,506.7 ms** (**87.17 MiB/s**, `trellis-server` peak RSS growth **+8.34 MiB** from `120,692 KiB` to `129,232 KiB`); `trellis svc import` finished in **8,738.2 ms** (**54.93 MiB/s**, `trellis-server` peak RSS growth **+28.81 MiB** from `86,400 KiB` to `115,904 KiB`), with all 10k KV values and 15 × 32 MiB SHA-256 checksums verified identically on destination.
  - `--release` runtime & transfer benchmarks (0 failures): `tools/perf/transfer.ts` (`echo/0/1` median **5.305 ms**, p95 **6.633 ms** vs Chunk 0 baseline `5.863 ms` / `7.142 ms`; 8 MiB `download-stream` **110.36 MiB/s**, `upload-stream` **79.12 MiB/s**, `upload-stream-store` **57.30 MiB/s**; 128 MiB `download-stream` **245.75 MiB/s**, `upload-stream` **214.61 MiB/s**, `upload-staged` **86.96 MiB/s**, `upload-persisted` **32.92 MiB/s**); `bench:runtime --lane=rust` (`rust/echo` **7.263 ms**, p95 **8.142 ms**; `64 KiB` `download-stream` **19.152 ms** / `upload-stream` **52.456 ms**; `1 MiB` `download-stream` **34.221 ms** / `upload-stream` **58.830 ms**; `first-process-resume-first-rpc` **110.861 ms**); `bench:runtime --lane=lifecycle` (`refresh-window-echo` **6.009 ms**, p95 **45.179 ms**, 1,207/1,207; `two-promoted-renewals` **120,218.58 ms**; `outage-reconnect-first-rpc` **851.027 ms**, 2/2).

---

### Chunk 2: P1 Rust Runtime, Service Bundle, NATS Cluster & Security Fixes

_Goal: Fix concrete security check omissions, waiting-job loss, leaked background tasks, poison-message crash loops, webhook DoS, SQLite pragmas, and 3-node NATS `R=1` replication._

- [x] **`service_bundles.rs` security, job-preservation, stream-limit & non-blocking spool fixes (Chunk 2A)** (`crates/runtime/src/platform/auth/service_bundles.rs`, `diagnostics.rs`, `administration.rs`, `crates/protocol/src/transfer.rs`, SDKs):
  - Lifted the 512 MiB staging cap and extended the grant lifetime from 15m (`TRANSFER_OPERATION_UPLOAD_LIFETIME_SECONDS`) to 60m (`TRANSFER_OPERATION_STREAM_LIFETIME_SECONDS = 3_600`) for direct `stream;` Operations (`Deployments.Import`) across `crates/protocol`, `crates/protocol-wasm`, `crates/trellis`, `ts/packages/trellis`, `design/operations/trellis-operations.md`, and `docs/static/llms-core.txt`.
  - Enforced `config.manageSecrets`, live DB `require_operator` before `export_id` lookup, `platform.manage` (session + live DB when `requires_platform`), and `EXPORT_LIFETIME` (3,600s) transfer expiry in `register_deployments_exports_download` (plus session/live `platform.manage` across export and import `--check`/initial/resume), and live DB `trellis.auth.v1:diagnostics.read` check in `Auth.Runtime.Diagnostics` (`crates/runtime/src/platform/auth/diagnostics.rs`).
  - Included `"jobs.jsonl"` in `restores_json` (`apply()`), moved `import_jobs_stream` before checking `active` instances with deterministic `Nats-Msg-Id` values and `created_json["jobs.jsonl"]` line-offset checkpoints, and updated `design/auth/service-export.md`.
  - Zeroized `Spool { key }` on drop, reused `SpoolReader.buffer`/`receive` chunk buffers, moved spool creation/AEAD sealing/flushing/`sync_all()` onto `tokio::task::spawn_blocking` via `AsyncSpoolWriter` + `AsyncContentWriter` + `AsyncEntryWriter` + `StreamPuller`, added 2-slot concurrent export/import `Semaphore`s, 60s `Weak<Exports>` expiry sweep, `ensure_spool_space` (`MIN_SPOOL_FREE_BYTES = 128 MiB`) preflight, and sanitized `failure()` logging (`error_id` without leaking internal `{error}` on wire).
  - **Chunk 2A Verification & Benchmarks (Complete):**
    - Tests & checks passed: `cargo xtask install`, `npm run browser:embedded`, `cargo test -p trellis-rs --lib service::operations` (1 passed), `cargo test -p trellis-runtime --lib` (256/257 offline; single failure is `DownloadPinned` network test in `platform/state.rs`), `cargo test -p trellis-cli --test doctor` (4/4), `cargo test -p trellis-cli --test service_export -- --test-threads=2` (7/7), `cargo fmt --check`, `cargo deny --offline check`, `build_llms_full.ts --check`, `prettier --check`, `scripts/check.sh clippy`, `scripts/check.sh typescript-checks`, and `scripts/check.sh build-fixtures`.
    - `--release` >512 MiB bundle benchmark (`bench_service_bundle.ts`, 10,000 KV + 16 × 32 MiB = 512 MiB store data, `bundleBytes = 538,843,288`): export **6,779.8 ms** (**75.52 MiB/s**, peak RSS **+13.34 MiB**), import **8,960.7 ms** (**57.14 MiB/s**, peak RSS **+28.14 MiB**), all 10k KV and 16 × 32 MiB SHA-256 readbacks verified.
    - `--release` concurrent-export RPC latency (`bench_export_rpc_latency.ts`, 4 concurrent `authDeploymentsGet` workers on 512 MiB export): idle (`377` RPCs) **p50 21.54 ms / p95 29.02 ms / p99 33.59 ms**; during 512 MiB export (`5,014.1 ms`, `1,396` RPCs) **p50 13.71 ms / p95 23.56 ms / p99 31.33 ms**.
- [x] **Fix `RuntimeOperationProvider::recover()` immortal task leak & `ConnectedServiceRuntime::run()` error teardown (Chunk 2B)** (`crates/trellis/src/service/operations.rs`, `router.rs`, `runtime_facade.rs`):
  - Replaced detached per-operation recovery loops with one deployment-scoped `run_operation_recovery` task owned by `ConnectedServiceRuntime::run()` (cancelled on shutdown or `LogicalTerminalCause::Closed`, shared `list_nonterminal()` scans, `Backoff` + `LogLimit`, bounded join/abort before `shutdown_native_runtime()`), and updated `run()`'s startup-failure and `ended` error paths to stop job hosts, drain/hand back event intake, end live sessions, shut down transfer tasks, and shut down/abort the native runtime cleanly.
- [x] **Isolate poison messages across events & jobs instead of crashing all replicas (Chunk 2B)** (`crates/trellis/src/service/runtime_facade.rs`, `crates/trellis/src/jobs/history.rs`, `runtime_ref.rs`, `runtime_worker.rs`):
  - Isolated malformed JSON in ephemeral event listeners (`continue`), malformed `ConsumerReplayEnvelope` messages (`message.term()`), and corrupt job work payloads or lifecycle history (`HistoryReadError::Decode` -> `AckKind::Term`); replaced fixed durable-event retry sleeps with `Backoff` + `LogLimit` (`wait_durable_retry` woken by `drain.draining()`) and rate-limited job worker receive warnings via `LogLimit`.
- [x] **Fix CLI ULID `--instance` lookup, poisoned mutex recovery & workspace lint (Chunk 2B)**:
  - Treated ULID `--instance` arguments as definitive `instanceId` lookups (rejecting misses instead of falling back to `title`, and rejecting ambiguous titles with matching IDs) in `crates/cli/src/app/config.rs`.
  - Recovered poisoned mutexes via `PoisonError::into_inner` in `crates/trellis/src/client/health.rs`, `crates/trellis/src/jobs/registry.rs`, and `crates/trellis/src/telemetry/instruments.rs`, and added `rust.unsafe_op_in_unsafe_fn = "warn"` to `[workspace.lints]` in `Cargo.toml`.
  - **Chunk 2B Verification & Benchmarks (Complete):**
    - Tests & checks passed: `cargo test -p trellis-rs --lib` (**170/170**, including new poisoned mutex recovery tests in `health.rs`/`registry.rs`/`instruments.rs` and `worker_terminates_poison_work_and_lifecycle_messages_without_stopping`), `cargo test -p trellis-rs --test integration` (5/7 offline; the 2 failures explicitly require network `DownloadPinned` in fresh tempdirs), `cargo test -p trellis-cli --test prompted_commands` (`an_instance_id_names_only_the_instance_with_that_id`, `a_deployment_id_names_only_the_deployment_with_that_id`, `revoking_a_secret_with_its_instances_disconnects_them` passed), `testkit` live suites (`ephemeral_service_listener_drops_poison_payload_and_keeps_serving`, `durable_replay_listener_terms_malformed_envelope_and_keeps_serving`, `ephemeral_events_authenticate_before_yielding_typed_payloads`, `operation_lifecycle::*` 5/5 including `operation_recovery_stops_on_shutdown_and_error_teardown_closes_runtime`, and `service_unavailable` 3/3), `cargo fmt --check`, `cargo deny --offline check`, `build_llms_full.ts --check`, Prettier, `scripts/check.sh clippy` across all feature sets + `rust-width`, `scripts/check.sh typescript-checks`, and `scripts/check.sh build-fixtures`.
    - `--release` baseline regression guard (`0` errors): `tools/perf/transfer.ts` (`echo/0/1` median **4.237 ms**, p95 **5.175 ms** vs Chunk 1 `5.305 ms` / `6.633 ms`; 8 MiB `download-stream` **121.98 MiB/s**, `upload-stream` **83.85 MiB/s**; 128 MiB `download-stream` **258.60 MiB/s**, `upload-stream` **229.94 MiB/s**, `upload-staged` **88.66 MiB/s**, `upload-persisted` **35.39 MiB/s**); `bench:runtime --lane=rust` (`rust/echo` **6.465 ms**, p95 **8.168 ms**; `64 KiB` `download-stream` **19.961 ms** / `upload-stream` **54.732 ms**; `1 MiB` `download-stream` **33.580 ms** / `upload-stream` **73.612 ms**; `8 MiB` `download-stream` **77.763 ms** / `upload-stream` **124.986 ms**; `first-process-resume-first-rpc` **111.117 ms**).
- [x] **Fix O(N²) CPU + unbounded memory DoS in webhook per-IP failure limiter (Chunk 2C)**:
  - Replaced unbounded `HashMap::retain` and `buckets.clear()` overflow resets in `crates/runtime/src/platform/webhooks/limits.rs` with a zero-dependency O(1) slab-backed `BoundedLru` (`MAX_TRACKED = 100_000`), normalized IPv6 `/64` prefix aggregation (`ClientKey::V6Prefix`, preserving `to_ipv4_mapped()` IPv4 keys), and `PoisonError::into_inner` recovery across `take`/`failing`/`failed`.
- [x] **Fix the 3-node NATS cluster `R=1` stream/KV replication bug (Chunk 2C)**:
  - Added `[nats] replicas` (validated 1..=5 and `<= 1` when `managed = true`, defaulting `[leases] replicas` via `fill_defaults()`) and `RuntimeConfig::jetstream_replicas()` (`[nats] replicas` -> `[leases] replicas` -> `1`) in `crates/runtime/src/config/mod.rs` and `AuthSettings.jetstream_replicas` in `crates/runtime/src/platform/auth/sqlite.rs`.
  - Propagated and converged `num_replicas` across `crates/runtime/src/resources.rs` (`ExpectedRuntimeResources` + `stream_update`), `crates/runtime/src/platform/mod.rs` (`MATERIAL_BUCKET`, `REVOCATION_BUCKET`, `IDENTITY_BUCKET`), `crates/runtime/src/platform/state.rs`, `crates/runtime/src/platform/webhooks/mod.rs` (`DEDUPE_BUCKET` + `TRELLIS_WEBHOOKS_*`), `crates/runtime/src/platform/auth/framework_storage.rs` (Operation KV/Object stores), `crates/runtime/src/platform/auth/resources.rs` (`JOBS_KEYS_*`, service `kv`/`store`), `crates/runtime/src/platform/auth/service_bundles.rs`, and `crates/runtime/src/backup.rs` (`apply_staged_restore`), and updated `trellis-server nats new`, `crates/server/config.example.toml`, `docs/src/routes/guides/running-trellis/{binaries,upkeep}/+page.md`, `docs/static/llms-core.txt`, and `docs/static/llms-full.txt`.
- [x] **Fix SQLite per-connection pragmas & partial-config WAL defaults (Chunk 2C)**:
  - Enforced `busy_timeout`, `PRAGMA foreign_keys = ON`, `PRAGMA journal_mode = wal` (when not already WAL), and `PRAGMA synchronous = normal` on every opened file connection in `crates/runtime/src/storage/mod.rs` (plus `foreign_keys = ON` on `snapshot_and_migrate`), `crates/events-runtime/src/storage/mod.rs`, `crates/jobs-runtime/src/storage/mod.rs`, and `crates/runtime/src/platform/webhooks/records.rs` (plus `foreign_keys = ON` on `open_in_memory`), and applied partial-section SQLite defaults (`journal_mode = "wal"`, `busy_timeout_ms = 5_000`, `single_writer = true`) in `fill_defaults()` and `"wal"` default in `StorageConfig::resolve_backend()`.
  - **Chunk 2C Verification & Benchmarks (Complete):**
    - Tests & checks passed: `cargo test -p trellis-runtime --lib` (`265/266` offline; only failure is `DownloadPinned` DNS test in `platform::state`), `config::` (`26/26`), `storage::` (`11/11`), `platform::webhooks::` (`8/8`), `platform::auth::tests::resources::` (`4/4` including real 3-node NATS `R=1 -> R=3` convergence), `trellis-events-runtime` (`35` lib + `5` `dead_letters_nats` + `2` `projection_history_nats` + `1` `projector_nats`), `trellis-jobs-runtime` (`60` lib + `1` `key_format_test` + `1` `retention_nats` + `1` `wire_models_test` + `4` `worker_presence_test`), `trellis-server --test nats_reach` (`4/4` including `trellis-server nats new --servers 3` 16-stream `R=3` cluster & node-loss survival), `trellis-cli --test service_export -- --test-threads=2` (`7/7`), `cargo fmt --check`, `cargo deny --offline check`, `build_llms_full.ts --check`, Prettier, `scripts/check.sh clippy` across all feature sets + `rust-width`, `scripts/check.sh typescript-checks`, and `scripts/check.sh build-fixtures`.
    - `--release` Webhook 200k IPv6 `/64` flood (`Limits`): `200,000` `failed` + `failing` calls completed in **114.57 ms** (**1.75M ops/sec**, mean **547.9 ns**, p50 **381 ns**, p95 **601 ns**, p99 **1,857 ns**, `tracked = 100,000`, `VmRSS` delta **+33,888 KiB**).
    - `--release` SQLite on-disk (`btrfs` `/dev/sda3`) `PRAGMA synchronous = FULL` vs `NORMAL`: `EventsStore` (`insert_event`) **682.8 -> 4,697.1 ops/sec** (**p50 778 -> 84 µs**); `SqliteJobsStore` (`upsert_job`) **402.5 -> 3,211.2 ops/sec** (**p50 1,875 -> 130 µs**); webhook `Records` (`insert`) **1,502.7 -> 11,244.2 ops/sec** (**p50 620 -> 51 µs**).
    - `--release` NATS 1 KiB `R=1` vs `R=3` cluster & baseline regression guard (`0` errors): `R=1` stream publish **8,433.2 ops/sec** (`p50 115.7 µs`) / KV put **7,678.3 ops/sec** (`p50 130.3 µs`) / KV get **8,241.1 ops/sec** (`p50 114.8 µs`) vs `R=3` Raft quorum publish **3,173.1 ops/sec** (`p50 276.3 µs`) / KV put **3,084.9 ops/sec** (`p50 315.1 µs`) / KV get **9,588.6 ops/sec** (`p50 100.4 µs`); `tools/perf/transfer.ts` (`echo/0/1` median **4.190 ms**, p95 **5.398 ms**; 8 MiB `download-stream` **135.11 MiB/s**, 128 MiB `download-stream` **256.31 MiB/s**, `upload-stream` **220.74 MiB/s**); `bench:runtime -- --lane=rust` (`rust/echo/0/1` **7.743 ms**, p95 **8.444 ms**; 8 MiB `download-stream` **72.273 ms**, `upload-stream` **109.776 ms**; `first-process-resume-first-rpc` **99.385 ms**).

---

### Chunk 3: P1 TypeScript SDK Correctness, Busy-Polling Elimination & Memory Bounds

_Goal: Eliminate 20 Hz / 10 Hz JetStream KV busy-polling, permanent revocation-overload latches, leaked `Live` pumps, unbounded maps/WASM handles, and `AsyncResult` bugs._

- [x] **Replace permanent revocation `#overloaded` latch with timed recovery** (`ts/packages/trellis/auth/authority.ts:1100-1145`): Match Rust's `revocation_overflow_until` (`crates/trellis/src/client/authorization/provider_cache.rs:2700-2708`) and prune expired entries on read/check paths.
- [x] **Fix `LiveSubscription[Symbol.asyncDispose]()` missing `#cancel()`** (`ts/packages/trellis/live/subscription.ts:489-493`): Call `this.#cancel()` before `await this.#settleClose()` so `await using` stops `runPump` and resolves `closed` / `observationClosed`.
- [x] **Eliminate 20 Hz + 10 Hz JetStream KV polling in TS Operations** (`ts/packages/trellis/service/runtime/core.ts`):
  - Wake `#nextSignalAfter` via `runtime.signalWaiters` + a single shared bucket `TypedKV.watch` stream instead of 50ms `loadOperationRecord` loops; store cancellation watches keyed by value (`${operationId}:${ownerInstanceId}:${ownerConnectionId}:${ownerEpoch}`) and clear on `stop()`; release `transferSession` and `#activeOperationFences` on duplicate `invocationId` CAS loss; remove per-update dual `info` log lines in `#emitOperationUpdate`.
  - Multiplex `#runOperationWatchSource` onto the shared `#ensureOperationRecovery()` watcher (awaiting `#operationRecoveryInstall` when already initialized) instead of opening a per-observer `TypedKV.watch(operationId)` JetStream consumer, and fix `TypedKV.watch()` early-return cleanup in `ts/packages/trellis/kv.ts` so `.return()` before first `.next()` releases the transport lease and stops the broker consumer.
  - Guard `SessionAuthorityOwner` and `TypedKV.watch()` against `nats.isDraining()` (`ts/packages/trellis/auth/authority.ts`, `kv.ts`) so `@nats-io/jetstream` `PushConsumerMessagesImpl` cannot start a leaked 5s `IdleHeartbeatMonitor` interval on a draining connection, and guard `#operationRecoveryScan` against late installation after `#operationRecoveryAbort` (`core.ts`).
- [x] **Evict terminal records & free WASM linear-memory handles**:
  - Bound/evict terminal entries in `core.ts` (`#operations`, `#operationUpdateSequences`, plus `WeakMap`-backed `#watchOperationTransportClose` fanout replacing per-operation `transportNc.closed().then(...)` `PromiseReaction` retention), `ts/packages/trellis/service/runtime/service.ts` (`JobLifecycleTracker`), and `ts/packages/trellis/tasks.ts` (`TrellisTasks.#tasks`).
  - Explicitly call `.free()` on `CatalogHandle` and `ProviderCertificateHandle` upon `SessionAuthorityOwner.stop()`, cache eviction, and construction failures (`ts/packages/trellis/auth/authority.ts`, `protocol_wasm.ts`).
- [x] **Fix `DurableEventConsumers`, client `operations.ts`, `prepare()`, and `@oatscenter/result`**:
  - Replace the 25ms tight respawn + unthrottled error logging in `ts/packages/trellis/session/durable_events.ts` with `Backoff` + a TS `LogLimit` helper (`ts/packages/trellis/backoff.ts`), and `term()` malformed replay JSON.
  - Forward `options?.observationSignal` in `startObservedOperation` (`ts/packages/trellis/operations.ts`), catch synchronous `schema.encode` throws inside `AsyncResult` in `invokeOperation`/`signal`, bound `cancel()` polling with `Backoff` + `AbortSignal`, switch `Trellis.prepare()` (`ts/packages/trellis/session.ts`) to `encodeRuntimeSchema` preserving `ValidationError`, and update `ts/packages/trellis/health_transport.ts` to prepare once without double-encoding `HealthHeartbeatSample`.
  - Fix `AsyncResult.any` and `AsyncResult.all` short-circuiting (`ts/packages/result/result.ts`), make `Result.context()` non-mutating via `Proxy` (`contextualizeError`), and drop the unused `typebox` dependency (`ts/packages/result/error.ts`, defining `UnexpectedErrorDataSchema` locally in `ts/packages/trellis/errors/index.ts`).
- **Chunk 3 Verification & Benchmarks (Complete):**
  - Added `--lane=waiting-operations` (`benchmarks/runtime/{contract.trellis,trellis.lock,model.ts,worker.ts,run.ts}`) and new tests in `ts/packages/result/tests/result_test.ts`, `ts/packages/trellis/{backoff_test.ts,tasks_test.ts,kv_test.ts,live/subscription_test.ts,auth/authority_test.ts}`, and `ts/integration/live_operation_test.ts`.
  - Checks passing after the final edit (`authority.ts`, `kv.ts`): Prettier check, `@oatscenter/trellis` build + `link_checkout_modules.ts` + `npm run browser:embedded`, `tsc` (`@oatscenter/trellis`, `benchmarks`, `ts/integration`), `svelte-check` (`@trellis/console`, `@trellis/oauth-portal`), `node docs/scripts/build_llms_full.ts --check`, `cargo fmt --check`, `cargo deny --offline check`, debug `trellis`/`trellis-server` build, offline `cargo clippy --workspace --all-targets` (default and `trellis-rs/event-store-sqlite,trellis-rs/event-store-postgres`), `ts/packages/trellis/auth/authority_test.ts` (`1/1`), `ts/packages/trellis/kv_test.ts` (`6/6`), and `ts/integration/runtime_test.ts` (`24/24`, clean exit 0).
  - Broader Chunk 3 suites passing before the final `isDraining()` / `#operationRecoveryScan` close guards (and `core.ts` consumer/close-listener fixes for earlier unit runs): `@oatscenter/result` (`49/49` after final `result` edits), `@oatscenter/trellis` non-network suite (`251/251`; `ts/packages/trellis/native/npm_install_test.ts` blocked in offline sandbox because it runs `npm install` against `registry.npmjs.org`), and 10 live TS integration suites (`live_operation_test.ts` `5/5`, `operation_control_test.ts` `11/11`, `operation_generation_continuity_test.ts` `1/1`, `operation_storage_interop_test.ts`, `health_generation_continuity_test.ts` `1/1`, `events_test.ts`, `event_publish_deadline_test.ts` `1/1`, `jobs_generation_slots_typescript_test.ts` `2/2`, `jobs_retained_refs_typescript_test.ts` `1/1`).
  - `--release` Benchmarks (run sequentially after the `core.ts` consumer/close-listener fixes, prior to the final `isDraining()` / `#operationRecoveryScan` close guards; `0` errors across all runs):
    - `--lane=waiting-operations` (`concurrency=100`, `idleSecondsActual=5.001`): `kvEventsTotal = 614`, `idleKvDirectGets = 0`, `idleKvStreamMsgGets = 0`, `idleKvGetsTotal = 0`, `idleKvGetsPerSec = 0`, `signal-wakeup` (`attempts = 100`, `errors = 0`, median `2 ms`, p95 `3 ms`), `signal-delivery` (median `7.301 ms`, p95 `8.701 ms`).
    - 10,000-op/job memory plateau (`CONCURRENCY = 10`, `node --expose-gc`, `207.6 s`, `0` errors): `0 -> 1k -> 2.5k -> 5k -> 7.5k -> 10k` Node RSS `230.60 -> 245.98 -> 254.19 -> 251.51 -> 250.65 -> 253.41 MiB` (`-0.78 MiB` across `2.5k -> 10k`), `heapUsed` `48.57 -> 50.43 -> 50.78 -> 51.15 -> 51.33 -> 51.64 MiB` (`+0.86 MiB` across `2.5k -> 10k`), `external` `9.97 -> 15.55 -> 15.67 -> 15.11 -> 14.12 -> 15.87 MiB`.
    - Baseline regression guards & matched A/B comparisons (`06bbf2327` vs Chunk 2C `5abeae47c`, `0` errors across all runs):
      - Matched `--lane=typescript` A/B (`samples=5, calls=40, warmups=1, sizes=65536,1048576`): `echo/0/1` `4.86 -> 4.97 ms` (`+2.3%`, `n=200`), `operation-progress-complete/0/1` `56.85 -> 46.77 ms` (`-17.7%`), `event-publish-ephemeral-receive/0/1` `5.02 -> 3.76 ms` (`-25.1%`), 64 KiB transfers faster across the board (`download-stream` `24.90 -> 20.45 ms` [`-17.9%`], `upload-stream` `44.16 -> 33.14 ms` [`-25.0%`], `upload-staged` `53.15 -> 38.31 ms` [`-27.9%`], `upload-persisted` `88.08 -> 60.17 ms` [`-31.7%`]); matched Chunk 0 smoke comparison (`samples=2, warmups=0`) confirmed earlier `64 KiB` noise affected HTTP equally (`+21.0%`–`+67.1%` vs `1c962755e`).
      - Matched `--lane=transfer` A/B (`samples=5, calls=40, warmups=1, sizes=8388608`): `echo/0/1` `5.919 -> 6.142 ms` (`+3.8%`, `n=200`), `download-stream/8388608` `76.573 -> 73.483 ms` (`-4.0%`), `upload-stream/8388608` `100.168 -> 87.114 ms` (`-13.0%`), `upload-persisted/8388608` `369.998 -> 320.234 ms` (`-13.4%`); 128 MiB `tools/perf/transfer.ts` (`download-stream` `261.69 MiB/s`, `upload-stream` `222.67 MiB/s` vs 2C `256.31` / `220.74 MiB/s`).
      - Warmed `--lane=rust` (`samples=5, calls=40, warmups=1, sizes=8388608`, `crates/` diff `5abeae47c..06bbf2327` empty): `rust/echo/0/1` `5.429 ms` (`n=40`, vs 2C `7.743 ms`), 8 MiB `download-stream` `77.728 ms` (`102.92 MiB/s`), `upload-stream` `106.467 ms` (`75.14 MiB/s`, vs 2C `109.776 ms`), `first-process-resume-first-rpc` `87.868 ms` (vs 2C `99.385 ms`).

---

### Chunk 4: P1 Console (`web/`), Auth Portal (`portal/`) & Docs Fixes

_Goal: Resolve permission leaks, form data-corruption traps, multi-instance health blind spots, broken Portal inputs/dark-mode contrast, and `llms-*.txt` drift._

- [x] **Console auth, permission & shell fixes**:
  - `web/src/lib/commands.ts` & `web/src/lib/components/AppShell.svelte`: Gated `presetViews` in `buildCommandIndex` on visible `navSections` and `canPerform(authority, view.operation)` so unprivileged Members cannot see admin views in `⌘K` (with tests in `web/src/lib/commands.test.ts`).
  - `web/src/lib/components/AuthenticatedApp.svelte` & `web/src/routes/console/(app)/+layout.svelte`: Handled `snapshot.state === "forbidden"` explicitly, enforced `allowAutomaticSignIn()` on auto-redirects (rendering `SignInFailed` when stopped), used `resolveConsolePath` in `goToConsole()`, and removed the stuck `showConnectingModal` overlay.
- [x] **Console form data-integrity & admin observability fixes**:
  - `web/src/lib/components/SettingValue.svelte`, `web/src/lib/console/settings.ts` & `settings.test.ts`, `web/src/lib/components/ParticipantSettings.svelte`: Added `MapDraft` with stable row IDs (preventing numeric-key cursor jumps), blocked Save on duplicate/empty keys, enabled `Undo` on modified secret fields, and normalized draft conflict comparison via `toJson`.
  - `web/src/routes/console/(app)/admin/events/+page.svelte`: Removed unreachable ghost statuses `"missing-key"` / `"untrusted-key"` (`EventsMetricsResponseSummaryByVerificationStatus` only emits `verified`, `untrusted_signer`, `invalid_signature`), switched `verificationCount()` to an exhaustive `switch`, and classified optional-permission denial primarily by `projectConsoleError(loadError).code`.
  - `web/src/routes/console/(app)/admin/health-events/+page.svelte` & `admin/jobs/+page.svelte`: Added an instance selector (sorting unhealthy/degraded/offline replicas first), used status-filtered `healthSummary` calls for global top-tile counts, fixed degraded check badge status, and registered `<svelte:document onvisibilitychange={handleVisibilityChange} />`.
  - `web/src/routes/console/(app)/profile/+page.svelte`, `crates/builtin-contracts/src/builtin_source/auth_types.trellis`, `crates/runtime/src/platform/auth/{profiles.rs,profiles_tests.rs,rpc_users.rs,rpc_users_tests.rs,oauth/portal.rs}`, `crates/cli/src/app/auth.rs`: Added `clearGivenName` / `clearFamilyName` (setting `source = "unset"` to satisfy SQLite's `CHECK` constraint symmetrically with `clear_email`), added `DraftConflicts` + `rebaseDraft`, and converted the password modal to native `<dialog>.showModal()`.
  - `web/src/lib/console/enrollment.ts` & `enrollment.test.ts`, `web/src/lib/components/EnrollmentSecrets.svelte`, `ts/browser/console_enrollment.browser_test.ts`: Fixed local-TZ end-of-day expiry parsing (`<input type="date">`), adopted `DraftConflicts` + `<ConfirmationModal>`, and preserved sub-hour/fractional retirement policies.
  - `web/src/lib/components/Term.svelte` & `web/src/console.css`: Scoped CSS `anchor-name` / `position-anchor` per instance via `$props.id()`; disambiguated shared workspace API titles in `PermissionGroups.svelte`; removed global `web/src/portal.css` and its import from `web/src/web.css`; fixed `aria-activedescendant` in `CommandPalette.svelte` and `aria-controls` / `role="menu"` in `ActionMenu.svelte`.
- [x] **Auth Portal fixes**:
  - `portal/src/portal.css`: Styled `input[type="email"]` alongside `text` and `password`.
  - `portal/src/App.svelte` & `web/src/routes/console/(app)/admin/sign-in/appearance/+page.svelte`: Stopped light-mode `theme.colors` from bleeding into dark mode when `darkColors` is unset, and initialized Appearance color pickers to real `LIGHT_DEFAULTS` / `DARK_DEFAULTS`.
  - `portal/src/App.svelte`, `crates/runtime/src/platform/auth/oauth/{theme.rs,http.rs,device.rs,upstream_http.rs,account.rs}`, `ts/browser/{portal_lapsed_links,portal_theme,device_code_sign_in}.browser_test.ts`: Normalized enrollment codes on paste + renewed CSRF cleanly on `/device-enrollment`, guarded empty `returnTo` on `/logout`, preserved `transaction` across HTML `/portal/device` typos & `slow_down`, served `/portal-theme/palette.css`, and applied installation branding/theme stylesheets cleanly to server-rendered `account::html()` pages.
- [x] **Documentation & LLM guide sync**:
  - Updated `trellis_device_name` wording and removed stale `trellis identity grants set` section in `docs/static/llms-core.txt`; updated `{ contract }` -> `{ request }` in `design/core/frontend-svelte-patterns.md` (left `docs/static/llms-typescript.txt:581` untouched because `runtime.connectClient` in `ts/packages/trellis-testkit/src/runtime.ts` genuinely takes `contract`); added all `0.100` user/operator guides from `docs/sidebar.json` to `docs/static/llms.txt`; regenerated `docs/static/llms-full.txt`.
- **Verification & Benchmark Gate (`06bbf2327` -> Chunk 4 HEAD):**
  - **Embedded UI bundle sizes (`du -sb`)**: `crates/runtime/generated/web` `4,257,979 -> 4,262,939` B (`+4,960` B / `+0.12%`); `crates/runtime/generated/portal` `87,802 -> 88,409` B (`+607` B / `+0.69%`).
  - **Unit, lint, typecheck & Rust checks**: `npm test --workspace @trellis/console` (`179` passed), `npm run test:build --workspace @trellis/oauth-portal` (`1` passed), `cargo test -p trellis-runtime --lib platform::auth` (`180` passed, `0` failed), `scripts/check.sh typescript-checks` (`0` errors / `0` warnings across TS packages, `@trellis/console`, `@trellis/oauth-portal`), `scripts/check.sh clippy`, `scripts/check.sh build-fixtures`, `cargo fmt --all --check`, `cargo deny --offline check` (`advisories ok, bans ok, licenses ok, sources ok` — networked `cargo deny check` inside `check.sh lint` requires online access), Prettier check, `node docs/scripts/build_llms_full.ts --check`, `cargo xtask rust-width`, and `cargo xtask install --skip-protocol-wasm` all passed.
  - **Offline Playwright browser suite**: `46` offline `ts/browser/*.browser_test.ts` files + `nats_response_gate_test.ts` (`published_packages.browser_test.ts` excluded offline due to missing `target/test-registry/`): `135` passed, `0` failed.
  - **Matched `--lane=typescript` benchmark** (`samples=5, calls=40, warmups=1, sizes=65536,1048576, sessions=1, idle-seconds=1`, `0` errors in `/tmp/trellis-ab-ts-3` and `/tmp/trellis-chunk4-after-ts`; `bench:runtime -- --lane=browser` and `tools/perf/connect.ts` blocked by pre-existing esbuild `node:*` browser bundling & non-headless display requirements): `trellis/echo/0/1` `4.966 -> 4.719 ms` (`-5.0%`), `fresh-login-first-rpc` `293.972 -> 255.897 ms` (`-13.0%`), `resume-first-rpc` `190.561 -> 146.602 ms` (`-23.1%`), `operation-progress-complete` `46.774 -> 40.358 ms` (`-13.7%`), `job-key-contention` `8635.760 -> 6939.781 ms` (`-19.6%`), `1 MiB` `download-stream` `37.520 -> 35.298 ms` (`-5.9%`), `upload-persisted` `127.141 -> 112.482 ms` (`-11.5%`), `upload-stream` `56.467 -> 50.916 ms` (`-9.8%`), `upload-stream-store` `75.147 -> 65.386 ms` (`-13.0%`), with expected short-sample host variance on `http/fresh-connection-first-get` (`+149.0%`) and `64 KiB` (`+7.3%`..`+28.2%`, shared with `http/upload-stream/65536` `+17.5%`).

---

## 5. Phase 2 — Post-`0.100.0` Optimization, Cloud Seam Prep & Operator Parity (Shipped in `v0.101.0`–`v0.101.3`)

### Chunk 5: Codegen Reachability Tree-Shaking, Codec Speed & IDL Ergonomics (`76957dffe`, plus `#212`/`#214` + cycle-tracking fixes in `v0.101.1`–`v0.101.3`)

- [x] **Fixed the three `bench:runtime:suite` harness regressions observed on `v0.100.0`** (`benchmarks/runtime/{browser,run,worker}.ts`).
- [x] **Tree-shook transitive dependency packages in `codegen-ts` & `codegen-rust`** (`crates/codegen-ts/src/lib.rs`, `crates/codegen-rust/src/lib.rs`).
- [x] **TS codec & type-checking optimizations:** Shared `Timestamp`/`Ulid`/`JsonValue` aliases, SCC-only `codecs.recursive(...)`, and strict `Input` vs open `Output` interfaces (with collision fixes in `#212` and `#214`).
- [x] **Rust/TS codegen & IDL parity:** Rust `app`/`agent` `config` + `watch_availability()`, TS `participant.config()` reachability, reserved `health` on Rust `Device` clients, cross-workspace collision handling, typed Operation domain errors on TS `FailedOperationEvent`, `TypeExpression::Named` alias resolution + persistent nullable-alias cycle tracking (`v0.101.3`), job `backoff` ordering, numeric `accepts` version sort, inline field constraints, `map<string, T>`, and composite JSON `config` defaults.

---

### Chunk 6: `protocol-wasm` Consolidation & Postgres/S3 Seam Preparation (`4918e5972`)

- [x] **Benchmarked JS<->WASM boundary overhead** (`benchmarks/protocol-wasm/run.ts`).
- [x] **Consolidated pure protocol state machines in `crates/protocol` + `crates/protocol-wasm`** (`data_plane`, `live_state`, `transfer_state` reducers).
- [x] **Split runtime & Rust SDK monoliths onto repository/driver seams:**
  - Removed `&rusqlite::Connection` from Auth RPC/HTTP handlers (`PlatformRepository`, `EventsRepository`, `JobsRepository`); split `crates/jobs-runtime/src/storage/mod.rs` (4.4k -> 666 LOC) into `projector`, `queries`, `metrics`, `prune`, `repository`, `tests`.
  - Split Rust SDK monoliths (`operations/`, `runtime_facade/`, `runtime_worker/`) and `ts/packages/trellis/service/runtime/service.ts` (4.6k -> 1.25k LOC) behind narrow internal driver traits.
  - Cached `NatsKeyCoordinator` in `JobsWorkerIntake`, extracted `trellis-runtime-support`, and replaced Console `admin/services/[deploymentId]/+page.svelte` polling with `healthWatch`.
  - _Remaining monolith splits (`core.ts`, `session.ts`, `portal/src/App.svelte`) moved to **Phase 3 — Chunk 8** below._

---

### Chunk 7: Control-Plane Parity, Security Audit Exposure, Secret Rotation & Retention (`2a5cec157`, plus `#211`/`#213`/`#215` + browser wake keepalive in `v0.101.1`–`v0.101.3`)

- [x] **Exposed `auth_security_audit`:** `V2__platform_audit_and_retention.sql`, `Auth.Audit.Query`, `trellis audit`, Console Security Audit page, and Ed25519-signed archive-and-compact retention.
- [x] **CLI & Console workflow parity:** `trellis jobs` (`list`, `inspect`, `retry`, `cancel`, `dlq list|replay|dismiss`, plus all server filters in `#213`), expandable webhook attempt inspection + `Reverify`, inline/bulk DLQ `Replay`/`Dismiss`, diagnostics stuck/set-aside tables, and Light+Dark contrast previews on Appearance.
- [x] **Online `oauth_storage_key` rotation & bounded state retention:** Versioned key-ID sealed blobs, `trellis-server secrets rotate-storage-key` with SQLite write fencing, fail-closed keyring reload, 5-table startup ciphertext verification, and bounded platform/operation retention.
- [x] **Owner-only file-based `NativeOAuthCustody`:** Shipped in Rust (`crates/trellis/src/auth/custody.rs`) and TypeScript (`ts/packages/trellis/native/file_custody.ts`). _Settled decision: OS keychain custody stays in the `trellis` CLI and out of the SDKs._

---

## 6. Phase 3 — Shipped in `v0.102.0`

### Chunk 8: Split Remaining TypeScript & Auth Portal Monoliths (Complete)

_Goal: Finish breaking up the three remaining >1k LOC single-file monoliths without changing public APIs, wire behavior, or runtime performance._

- [x] **Split `ts/packages/trellis/service/runtime/core.ts` (5,042 -> 334 LOC):**
  - Extracted acyclic internal modules under `ts/packages/trellis/service/runtime/`: `core_context.ts` (484), `core_recovery.ts` (673), `core_updates.ts` (971), `core_watch.ts` (507), `core_control.ts` (790), `core_execute.ts` (718), and `core_mount.ts` (912).
- [x] **Split `ts/packages/trellis/session.ts` (4,864 -> 1,198 LOC):**
  - Extracted cohesive internal modules under `ts/packages/trellis/session/`: `context.ts` (205), `operation_store.ts` (125), `proofs.ts` (264), `facade_builders.ts` (273), `rpc_client.ts` (1,060), `rpc_provider.ts` (986), `live_transport.ts` (878), and `event_runtime.ts` (742).
- [x] **Split `portal/src/App.svelte` (1,402 -> 250 LOC):**
  - Extracted Svelte 5 view components and helpers under `portal/src/lib/`: `ConsentView.svelte` (462), `EnrollmentView.svelte` (304), `SignInView.svelte` (211), `DeviceActivationView.svelte` (139), `SignOutView.svelte` (104), `SwitchAccountForm.svelte` (19), `UpstreamRefusalAlert.svelte` (26), and `portal_helpers.ts` (98).
- **Verification & Benchmark Gate (Passed):**
  - `RUSTUP_TOOLCHAIN=1.100.1 bash scripts/check.sh quick` **4/4 passed** (`lint`, `clippy`, `typescript-checks` 0 errors/0 warnings across all TS packages, Console, and Portal, `build-fixtures`).
  - Embedded Portal bundle: `88,529 -> 91,851` B (`28.01 KiB` gzip); `npm run test:build --workspace @trellis/oauth-portal` **1/1 passed**; Portal Playwright tests **5/5** non-Dex cases passed.
  - Pure TS SDK unit tests **24/24** passed; live TS integration suites **44/44** passed (`kv_test.ts` 6/6, `live_operation_test.ts` 6/6, `operation_control_test.ts` 11/11, `runtime_test.ts` 21/21 non-Rust-fixture).
  - `--release` benchmarks (`0` errors): `--lane=waiting-operations` (`concurrency=100`, `idleKvGetsTotal=0`, `idleKvGetsPerSec=0.000`, `signal-wakeup` median `2 ms`, `signal-delivery` median `6.685 ms`); `--lane=typescript` (`trellis/echo/0/1` median `5.446 ms` / p95 `7.265 ms`, `1 MiB` `download-stream` `42.477 ms`, `upload-stream` `39.598 ms`).

---

### Chunk 9: Native IDL `schedule` on `job` (Complete — Shipped in `v0.102.0`)

_Goal: Let services declare durable recurring schedules directly on `job` resources in Trellis IDL, executed at-least-once by a leader-elected server scheduler with deterministic overlap/misfire semantics, runtime operator overrides, and forward-compatible storage/contracts._

#### Settled Design Decisions

1. **Execution Ownership & Manual Enqueue:**
   - Server-owned, leader-elected scheduler in `trellis-server` (`trellis-jobs-runtime` / `trellis-runtime`) enqueues durable jobs into the job's existing `JOBS` / `JOBS_WORK` queue with deterministic idempotent `Nats-Msg-Id` schedule-slot keys so failover never double-enqueues a tick.
   - Services can still enqueue the same `job` manually; scheduled runs carry `scheduledAt` / trigger metadata on the job handler context rather than polluting domain payloads.
2. **IDL Grammar, Expressions & Timezones:**
   - One optional `schedule { ... }` block per `job` resource supporting either:
     - 5-field cron: `cron "0 2 * * *";` with optional IANA `timezone "America/New_York";` (default `"UTC"`), OR
     - Fixed interval: `every 5m;` (minimum `1s`, UTC-independent).
   - **DST rules (IANA timezones):** Spring-forward nonexistent local times are skipped; fall-back ambiguous local times fire once on the first occurrence.
3. **Payload Rules:**
   - `payload` may be omitted on a scheduled `job` (unit/empty `{}` payload).
   - If `payload <Type>;` is declared, either all fields of `<Type>` are optional/defaulted, or `schedule { ... }` supplies a compile-time-validated literal `payload { ... };`.
4. **Overlap & Misfire Policies:**
   - Configurable in `schedule { ... }`:
     - `overlap skip;` (default) or `overlap queue;`
     - `misfire skip;` (default) or `misfire coalesce;` (enqueues at most one catch-up run with the latest missed `scheduledAt` after downtime).
5. **Lifecycle, Upgrades, Overrides & Service Bundles:**
   - Schedules keep firing while a deployment is enabled (bounded by `overlap` even if 0 service instances are connected) and stop when paused or detached.
   - Operators can **pause/resume**, **trigger now**, and **override `cron`/`every`/`timezone` per deployment** (and reset back to contract default) via CLI, Console, and additive `v1` RPCs.
   - Contract upgrades are non-breaking when adding/changing/removing `schedule`: non-overridden deployments update automatically and recompute `next_run_at`; explicit operator overrides are preserved across contract upgrades.
   - `trellis svc export` / `import` carries `paused` state and active operator schedule overrides in the logical bundle.

#### Implementation Tasks

- [x] **Design & Docs Spec (`design/jobs/trellis-jobs.md`, `design/contracts/trellis-idl.md`, `design/auth/service-export.md`):** Documented the settled `schedule` syntax, DST/overlap/misfire/override semantics, compatibility rules, and bundle representation.
- [x] **IDL Parser, Compiler, Compatibility & Codegen (`crates/idl`, `crates/codegen-rust`, `crates/codegen-ts`):**
  - Parsed/validated `schedule { cron | every, timezone?, overlap?, misfire?, payload? }` (5-field cron, IANA timezone, `every >= 1s`, literal payload validation, rejecting `schedule` + `key_concurrency`), canonical formatting, manifest projection, and non-breaking compatibility rules.
  - Surfaced schedule metadata on generated Rust/TS job descriptors and `scheduledAt` / trigger info on Rust & TS job handler contexts.
- [x] **Runtime Scheduler & Storage (`crates/jobs-runtime`, `crates/runtime`):**
  - Added ordered forward SQL migration (`V2__jobs_schedules.sql` in `jobs-runtime`) behind `JobsRepository` to persist schedule definitions, `paused`, operator overrides (`cron`/`every`/`timezone`), `next_run_at`, `last_run_at`, `last_job_id`, and skip/misfire counters.
  - Implemented leader-scoped scheduler loop with deterministic slot ULIDs & idempotent enqueue into `JOBS`/`JOBS_WORK`, per-row failure isolation & backoff, overlap/misfire handling, authoritative reconciliation on mutations, deployment lifecycle sync, and `trellis svc export` / `import` support.
- [x] **Built-in Contracts, CLI & Console Parity (`crates/builtin-contracts`, `crates/cli`, `web/`):**
  - Added additive `v1` RPCs for listing/inspecting schedules, pause/resume, trigger-now, and set/reset deployment schedule override.
  - Added `trellis jobs schedules {list,inspect,pause,resume,trigger,override,reset}` CLI commands and Console Jobs Schedules UI.
  - Updated `docs/` guides and `docs/static/llms-{core,rust,typescript}.txt` + regenerated `docs/static/llms-full.txt`.
- **Verification (Passed):**
  - Live Rust + TypeScript integration tests (`trellis-jobs-runtime` including `schedules_live`, `trellis-idl`, `upgrade`, `service_export`) and full `v0.102.0` CI pipeline (`47560419484`) passed.
  - _Optional follow-up:_ `--release` idle-scheduler microbenchmark (deferred with the full `bench:runtime:suite` archive in Section 8).

---

## 7. Phase 4 — Console & Portal UX Overhaul + Tenant Model (Shipped in `v0.102.0`)

### Chunk 10 (Bucket A): Console & Portal UX Polish (Complete)

_Goal: Address the operator UX findings from live `krishi.qlever.io` review while adhering to `web/DESIGN.md` (warm linen/bronze palette, plain language, IDs tucked behind copyable disclosures) and preparing the UI mental model for first-class Tenants by treating `trellis.*` as the **System (admin-only)** scope._

- [x] **System vs. Domain Scope Split (Tenant-Ready UI Lens):**
  - Added `web/src/lib/console/scope.ts` (`scope.test.ts`) to classify **System (Trellis)** vs. **Domain** (workspace) across **Services**, **Diagnostics → Health**, **Jobs**, **Events**, **Resources**, and **Roles**.
  - Folded `Connected apps` into **`Apps`** (`/admin/clients`) as horizontal tabs (`Registered apps` | `Active grants`) and removed the redundant sidebar entry.
- [x] **Detailed Service Page (`/admin/services/[deploymentId]`):**
  - Converted the 6 vertical sections into horizontal tabs (`Overview` | `Instances` | `Settings` | `Enrollment` | `Webhooks` | `Updates`) with graphical Overview stat cards + online progress bar, version/build clarity, and capacity bars on Enrollment secrets.
  - Added unit-aware numeric editors (`web/src/lib/console/units.ts` + `SettingValue.svelte` + `SettingInput.svelte`) for byte sizes (`B / KB / MB / GB`) and durations (`ms / s / min / hr`), converting cleanly to/from wire units.
- [x] **APIs Dotted-Name Tree (`/admin/apis/view`):**
  - Added `web/src/lib/console/api_tree.ts` (`api_tree.test.ts`) and `ApiActionTree.svelte` with 4-stat summary strip, proportional action-kind stacked bar, expand/collapse controls, vertical guide lines, search, and kind filters.
- [x] **Graphical Diagnostics, Grouped Resources & Health Layout:**
  - Upgraded `/admin/diagnostics` with 4 graphical KPI cards (progress bars for services healthy, JetStream storage, disk utilization, failures/backlog) and side-by-side **Workspace** vs. **Trellis System** health cards.
  - Upgraded `/admin/resources` with proportional stacked storage breakdown bar, `All | Workspace | System` scope filter, `By owner | By type` grouped cards, deep links to Jobs/Events/Webhooks/Services, and copyable disclosures for raw 43-char resource IDs.
  - Added scope filter pills and a proportional health distribution bar on `/admin/health-events`, plus scope filter pills on `/admin/services`, `/admin/jobs`, and `/admin/events`.
- [x] **Roles, Edit User & Portal Account Confirmation:**
  - Upgraded `PermissionGroups.svelte` to group APIs under **Workspace** vs. **System (Trellis)** with scope filter pills, search, capability groups primary, and individual permissions collapsed behind `Show individual permissions (advanced)`.
  - Refactored `/admin/users/edit` into a clean header card + horizontal tabs (`Profile` | `Roles & Access` | `Sign-in` | `Sessions & Security`).
  - Updated `crates/runtime/src/platform/auth/oauth/http.rs` (+ `prompt_tests.rs`) so normal OAuth Portal sign-ins consistently show the **"Continue as `<account>` / Use a different account"** confirmation card when an active Portal session is present, matching the device flow.

---

### Chunk 11 (Bucket B — Complete): First-Class Tenants, Per-Instance Settings UX & Resource Inspector

_Goal: Ship first-class Trellis Tenants (shared NATS + DB with tenant-scoped RBAC & ownership), multi-instance settings selective-apply + override-diff UX, and a permission-gated read-only Resource Inspector for KV, Store, and State._

#### Settled Design Decisions (via `/grill-me`)

1. **First-Class Trellis Tenants (Shared NATS + DB, Tenant-Scoped RBAC & Ownership):**
   - Built-in immutable `system` tenant (admin-only) + auto-created renameable `default` workspace tenant; existing non-system deployments, APIs, and resources automatically migrate into `default` via an additive forward SQL migration (`V3` in `crates/runtime`).
   - Global user accounts with per-tenant role memberships (a user can belong to 1+ tenants with different roles in each, plus global platform-admin for `system`).
   - Per-tenant API ownership: every installed API has an owning `tenant_id` (`system` for `trellis.*`, `default` for existing domain APIs, or the chosen tenant for new installs); `system` APIs remain consumable by all tenants while `api_id` stays globally unique within the installation.
   - Additive `v1` `Tenants.*` RPCs (`Tenants.List`, `Tenants.Get`, `Tenants.Create`, `Tenants.Update`, `Tenants.Delete`) and optional `tenantId` filter/assignment on deployments, APIs, resources, and roles.
2. **Per-Instance Service Settings Selective Apply & Override Diffs:**
   - Auth already supports per-instance config overrides (`Config.Get`/`Config.Set` with `instanceId`).
   - On multi-instance services, clicking **Save** prompts *"Apply to all instances, or only selected instance(s)?"*, and the Settings tab displays an inline **"Overrides active on N instances"** diff summary showing which fields differ per instance with one-click jump/clear.
3. **Permission-Gated Resource Inspector (`KV`, `Store`, `State`):**
   - Read-only inspection gated by a dedicated admin capability (`trellis.auth.v1:resources.inspectData`).
   - Paginated key/object listing with prefix filter, size/revision/updated/TTL metadata, bounded `64 KiB` formatted JSON/UTF-8 text preview (binary badge for non-text blobs), and download support for `Store` objects.

#### Implementation Tasks

- [x] **SQLite `V3` Forward Migration & Auth Tenants Domain (`crates/runtime`, `crates/builtin-contracts`):**
  - Added `V3__tenants.sql` (`auth_tenants` seeded with `system` and `default`, `tenant_id` on `auth_deployments`, `auth_accepted_apis`, `auth_roles`, backfilling `trellis.*` / system deployments & APIs to `system` and domain entities to `default`).
  - Added additive `v1` `Tenants.{List,Get,Create,Update,Delete}` RPCs and optional `tenantId` on `AuthDeployment`, `AuthAcceptedApi`, `AuthRole` in `trellis.auth@v1`.
  - Implemented `crates/runtime/src/platform/auth/tenants.rs` with CRUD, optimistic concurrency, and protection for built-in `system`/`default` and non-empty tenants.
- [x] **Permission-Gated Resource Inspector Backend (`crates/builtin-contracts`, `crates/runtime`):**
  - Added `trellis.auth.v1:resources.inspectData` capability and additive `v1` `Resources.{ListEntries,GetEntry}` RPCs in `crates/runtime/src/platform/auth/resource_inspector.rs` backed by real NATS JetStream KV, Object Store, and shared `trellis_state` inspection with `64 KiB` preview cap and JSON/text/binary/empty classification.
- [x] **Console Parity (`web/`):**
  - Added `/admin/tenants` management page wired to live `Tenants.*` RPCs.
  - Upgraded `ParticipantSettings.svelte` with the multi-instance Save target prompt (*Every instance* vs *Selected instances*) and inline per-instance override diff summary on both deployment-wide and per-instance views.
  - Added `ResourceInspector.svelte` panel on `/admin/resources` for `KV`, `Store`, and `State` resources gated by `resources.inspectData` (prefix filter, pagination, metadata, bounded `64 KiB` formatted preview, copy, and `Store` object download).
- [x] **Verification:**
  - Rust unit tests (`platform::auth::tenants`, `platform::auth::resource_inspector`, `platform::auth::audit`), Console unit tests (`189/189`), `npm run browser:embedded`, and `RUSTUP_TOOLCHAIN=1.100.1 bash scripts/check.sh quick` (`lint`, `clippy` + `rust-width`, `typescript-checks` 0 errors/0 warnings, `build-fixtures`) all passed.

---

### Chunk 12: First-Class Multi-Environment Tenants & Workspace Admin RBAC (In Progress — `feat/tenants`)

_Why needed: `v0.102.0` shipped only the Tenants data-model foundation (`auth_tenants`, `tenant_id` columns, `Tenants.*` CRUD RPCs, and `/admin/tenants`). To run isolated environments (e.g., `krishi-prod` and `krishi-dev`) of unmodified compiled Trellis services/apps on one `trellis-server` + `nats-server` with a unified Console, global user directory, and tenant-scoped Workspace Admins, Tenants require NATS Account-per-Tenant isolation, per-tenant runtime cells, scoped admin authority, CLI parity, export/backup v2, and a Console Tenant Switcher._

#### Phased Implementation Chunks

- [x] **Chunk 12A — `V4` Platform Schema, Chunk 11 Bugfixes & Live Tenant NATS Accounts:**
  - Fix Chunk 11 defects: fresh-install built-in `system` deployments assigned to `'default'`, `Tenants.Delete` checking `'removed'` instead of `'revoked'`, `Tenants.*` bypassing `store.mutate` (broken idempotency & missing audit), and missing `Tenants.{List,Get}` in `roles.manage`/`apis.accept`/`clients.manage`/`config.*`.
  - Add `V4__tenant_cells.sql` (`state`, `instance_id`, NATS account pubkey + sealed seeds/creds, `quotas_json` on `auth_tenants`; `tenant_id` on `auth_security_audit`, `auth_service_claims`, `auth_oauth_clients`; `auth_tenant_admin_entitlements`), register `auth_tenants` sealed columns in `rotate-storage-key`, mint/push per-tenant NATS Account JWTs live via `$SYS.REQ.CLAIMS.UPDATE`, and generalize `AuthCallout` to multi-account routing keyed by `/credential/transportAudience`.
- [x] **Chunk 12B — `TenantCell` Runtime Coordinator & `/t/<tenant>` HTTP / Subdomain Routing:**
  - Run isolated `<data_dir>/tenants/<tenant_id>/{platform,jobs,events,health,webhooks}.sqlite` cells + NATS accounts (`A_<TENANT>`) for non-default workspace tenants (keeping `default` on `secrets.nats.accounts.trellis` + root DBs for zero-downtime `v0.100.0`–`v0.102.1` upgrade continuity).
  - Bridge global users, Portal cookies, issuers, and package registries from `root_store`, mount `/t/{tenant}/...` (and optional `<tenant>.<tenant_base_domain>`), and route both root and tenant `/auth/service/{enroll,identity}` paths.
- [x] **Chunk 12C — Workspace Admin RBAC, Scoped Session Authority & Safe User Onboarding:**
  - Scope workspace roles to `role.tenant_id` (`system` roles remain installation-wide), emit signed `extensions["trellis.adminScope.v1"]` for `trellis.console`/`trellis.cli` sessions, and enforce anti-takeover rules + blind `AccountFlow.Requested` notification events for Workspace Admin password resets.
- [x] **Chunk 12D — Control-Plane Subsystems (`Jobs`, `Events`, `Health`, `Resources`, `Webhooks`, `Audit`) & Quotas:**
  - Add optional `tenantId?: AuthTenantId` across built-in `v1` contracts, dispatch in-process to target `TenantCell`s with `trellis.adminScope.v1` enforcement, expose live JetStream account usage & quotas on `Tenants.{List,Get}` and `Runtime.Diagnostics`.
- [ ] **Chunk 12E — CLI Parity (`trellis tenants` & `--tenant`) + Installation Export `v2` & Backup:**
  - Add global `--tenant` (`TRELLIS_TENANT`) and `trellis tenants {list,get,create,update,enable,disable,delete,use}`; support cross-tenant `trellis svc export`/`import --tenant`, `installation_export` format `2` (with automatic `v1` import compatibility), and multi-tenant `backup`/`restore`.
- [ ] **Chunk 12F — Console Tenant Switcher, Portal Badge & Docs:**
  - Add top-bar Tenant Switcher (`web/src/lib/console/tenant.svelte.ts`), upgrade `/admin/tenants` with counts/quotas/URLs/enable-disable, wire `tenantId` across all Console pages, show tenant title badge on Portal consent, and sync `design/`, `docs/`, and `llms-*.txt`.

---

## 8. Deferred Future Horizon (Keep Deferred For Now)

Once Phase 4+ is complete, the following work streams remain deferred and build directly on the shipped `v0.100.0` + `v0.101.0` + `v0.102.0` seams:

1. **PostgreSQL Runtime Backend (`tokio-postgres` + `deadpool-postgres`):** Implement the Chunk 6 async domain repository traits with `postgres/` baseline migrations, advisory-locked schema upgrades, and `FOR UPDATE SKIP LOCKED` workers enabling multi-replica active-active `trellis-server` deployments—benchmarked head-to-head against SQLite and `--http-tls` + Postgres baselines.
2. **S3-Compatible `BlobStoreDriver` & Direct Transfers:** Implement `store` resources and `presigned-https` `TransferGrant` streaming over S3/GCS/R2/MinIO—benchmarked via `tools/perf/transfer.ts` (`CPU core-s/GiB` and loaded Live p95) against NATS Object Store and raw HTTPS S3.
3. **Optional Postgres/Cloud `KvDriver` & Alternative Brokers:** Back `State`, `Operations`, and `kv` resources with Postgres (`LISTEN/NOTIFY`) or Redis/DynamoDB, followed by optional cloud queue/pub-sub drivers where needed.
4. **Remaining Platform Multipliers:** Declarative `trellis apply -f installation.toml --dry-run` GitOps, digest-verified OCI registry mirrors (`trellis registries mirror`), and a contract-native MCP server (`trellis mcp serve --app <agent-id>`). _(Workspace/deployment-scoped admin capabilities are now tracked in Chunk 12 above.)_
5. **Full Post-`v0.102.0` `--release` Baseline Archive:** Capture a full multi-repeat `bench:runtime:suite` baseline archive (and optional idle-scheduler microbenchmark) on an idle host when benchmarking major backend work (such as Postgres or S3).
