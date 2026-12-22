# Runtime performance

Run from the repository root on Linux. This uses the ordinary production server,
real NATS/JetStream, generated clients, and the existing testkit for isolated
provisioning. Execution does **not** build executables.

See the [Rust and Node benchmark instructions](../../paper/experiments/README.md)
to compare streaming transfers through an HTTPS reverse proxy.

```sh
cargo build --release -p trellis-server -p trellis-cli
cargo xtask install
npm run bench:runtime -- --output=/tmp/opencode/trellis-perf-baseline
npm run bench:runtime:report -- /tmp/opencode/trellis-perf-baseline
```

## Complete repeated suite

Build producer artifacts once, before measuring. The suite executes prebuilt
server/CLI/Rust binaries and a prebundled browser workload; it only generates
and type-checks the requested native IDL contract variants during preparation.

```sh
cargo xtask install
cargo build --release -p trellis-server -p trellis-cli
cargo build --release --locked --manifest-path benchmarks/runtime/native/Cargo.toml --target-dir target
npm ci
npm run bench:runtime:browser:build
npm run bench:runtime:suite -- --server=target/release/trellis-server --cli=target/release/trellis --rust-bin=target/release/trellis-performance --browser-bundle=benchmarks/runtime/browser.bundle.js --output=/tmp/opencode/trellis-perf-suite
```

Requires Node 24 or 26, npm 11, Linux, Python 3, `nats-server`, and Playwright Chromium
installed beforehand (`npm exec -- playwright install chromium`). No browser download or executable compilation occurs during measured
workloads. Every suite run gets an isolated runtime; measured cases run
**sequentially**, with deterministic order rotation across independent repeats.

Defaults: three repeats, seven samples, 1,000 RPCs, 64 KiB/1 MiB/8 MiB objects,
1/10/100/500 held sessions, 1/4 provider replicas, and 1/32/128 selected RPCs.
Override `--repeats`, `--samples`, `--calls`, `--sizes`, `--sessions`,
`--provider-counts`, `--actions`, and `--idle-seconds` explicitly. Larger curves
are opt-in; neither skips nor retries conceal failing points.

The top-level `report.md` links each detailed Markdown report and retains
between-run median ranges. `suite-summary.json`, `suite-runs.json`, raw
requests, resource samples, metadata, and logs are retained. Failed runs are
visible and never contribute a clean score. To compare a second suite with the
same host and configuration, add `--compare=/path/to/previous-suite`. To
regenerate or compare existing reports without rerunning workloads:

```sh
npm run bench:runtime:suite -- --output=/tmp/opencode/trellis-perf-suite --report-only --compare=/path/to/previous-suite
```

### Focused lanes

```sh
npm run bench:runtime -- --lane=rust --rust-bin=target/release/trellis-performance --output=/tmp/opencode/native-perf
npm run bench:runtime -- --lane=browser --browser-bundle=benchmarks/runtime/browser.bundle.js --output=/tmp/opencode/browser-perf
npm run bench:runtime -- --lane=lifecycle --output=/tmp/opencode/lifecycle-perf
npm run bench:runtime -- --providers=4 --output=/tmp/opencode/provider-perf
```

- Rust hosts generated Echo and transfer handlers and compares them with
  Axum/reqwest. First-process readiness includes real Device Code authorization
  and the first generated RPC. Both Rust upload paths read
  back persisted bytes and return their hash before completion.
  A second fresh process then resumes the saved Rust OAuth credential and measures
  `rust/first-process-resume-first-rpc` separately. This is the startup boundary
  comparable to the pre-OAuth saved-session baseline; first-time Device Code login
  is not relabeled as a resume. Authenticated provider responses remain enabled.
- Chromium loads the actual generated SDK, logs in through the real portal
  protocol, reconnects a saved session over WebSocket, and proves the first Echo
  result. Document TTFB, navigation-to-first-authorized-response, and
  transferred bytes are reported. This is SDK/page delivery, **not Console
  rendering**. Document, bundle, and WASM delivery deliberately use `no-store`.
  Browser latency defaults to one fresh-login/resume pair every 20 seconds
  (`--arrival-rate=0.05`); spacing is outside measured durations and is recorded
  in metadata. This avoids confusing single-user latency with authentication
  overload. Use `--arrival-rate=0` for an unpaced burst; production OAuth limits
  remain enabled and throttled samples fail. Different offered rates are not
  matched comparisons.
- Lifecycle uses a supported 120-second context window; metadata records the
  lifetime, lead, jitter, minimum-lifetime, and clock-skew settings. Real 10 Hz
  RPC traffic crosses two **verified authority promotions**, observed through
  the caller's public authority subscription rather than another role's database.
  Observation time is not issuance latency. TCP endpoint outages exercise real
  disconnection/reconnect followed by a verified RPC, without stopping the
  broker or bypassing authorization/readiness. The outage affects providers as
  well as the caller: recovery waits for both sides' connection readiness before
  issuing that RPC. Recovery duration includes provider readiness; the raw
  provider connection files retain reconnect counts.
- Provider scaling uses multiple processes with the same provisioned identity
  and resources: real replicas, not unrelated deployments. CPU sums across
  replicas use the workload's request count once, not once per process.
- Contract scaling authors native IDL, runs normal `trellis update/generate`,
  compiles generated consumers, provides the full RPC surface, and measures
  fresh login/resume through a real generated Echo as the selected permission
  surface grows. It is not a fabricated evidence-size or shape-only benchmark.

### CI tracking

`.github/workflows/performance.yml` is explicitly dispatched with a successful
**Pipeline run ID** from a trusted push or manual run that built artifacts. It pins that commit and consumes its already-built
server/CLI and generated/WASM artifacts. A producer builds native/browser
workloads once. Compare runs with the same runtime profile; release pushes measure the shipped optimization settings. Pipeline artifacts currently
expire after one day, so start performance measurement while they still exist.
Markdown appears in the job summary; the full report tree and raw evidence are
retained as a 30-day artifact. Nothing is published externally, and no automatic
noise-sensitive percentage threshold replaces functional failure checks.

For a smoke run:

```sh
npm run bench:runtime -- --samples=2 --calls=20 --sizes=65536,1048576 --sessions=1,3 --idle-seconds=1 --output=/tmp/opencode/trellis-perf-smoke
```

For fixed-arrival-rate RPC load, add
`--arrival-rate=1000
--max-outstanding=128`. The default is sequential
closed-loop requests. Fixed-rate latency starts at the offered time, includes
scheduler delay, and records drops when the outstanding-request limit is
reached. Drops fail the run. Do not compare different arrival-rate
configurations as if they measure identical workloads.

## Workloads

### Large-object streaming Transfer measurements

`node tools/perf/transfer.ts
--output=benchmarks/runtime/results/baseline --samples=3 --warmups=1` reuses this
runner's focused Transfer lane, with 8 MiB and 128 MiB objects. Override `--sizes`
for larger objects (up to the existing 512 MiB Operation upload limit). Fixture production, HTTP bodies, persisted
read-back and hashing stream with bounded buffers, rather than retaining objects.
The Rust lane also streams uploads, downloads and HTTP bodies, and measures
isolated backend reads/writes. Native per-transfer CPU windows are distinct from
the mixed-process startup window.

Storage-only measurements run in a finite, separately admitted worker after
provider readiness. Repeated large-object rounds do not consume the startup
deadline; a failed storage worker fails the run and leaves its diagnostic logs.

Both lanes measure Live time to first frame and Echo RPC latency when idle
and during a simultaneous upload and download of the largest configured size.
Node waits for both sources to start and uses a persisted upload. Rust waits
200 ms and uses a staged upload. Each probe series runs sequentially on a
50 ms schedule, up to 30 attempts. Loaded probes can start while either
direction remains active. The timer includes any late start, including time
waiting for an earlier probe to finish. Subtract each sample's
`schedulerDelayMs` from its `durationMs` before summarizing to measure time
from actual start. These probes measure opening a new Live observation.

Raw NATS additionally compares the same 64 KiB payloads with 16 versus 64
outstanding frames under the same 4 MiB byte cap. This separates frame-count
pressure from the larger-frame comparison. The 64-frame case is an unsigned
diagnostic control, **not** a change to Trellis v1 limits or a proposed public
tuning knob. Samples retain both requested window limits.

Reports distinguish source exhaustion (not delivery), authenticated Transfer
commit, and full read-back-verified Operation completion. Production wait metrics
are retained in `metrics-client.json` and `metrics-provider.json` (Rust also emits
`metrics-resume.json`); they separate credit waits from backend message waits.
All values include warmups and setup unless the file explicitly scopes them.
Periodic resource sampling reports observed memory peaks, not allocator counts.

Use `--diagnostics` for a **separate diagnostic run**. Its passive privileged
broker observer records actual DATA size distributions, Object Store publish-to-
ACK timings, fetch-to-first-response timings and consumer INFO counts in
`transfer-diagnostics.json`. Only bounded aggregates are retained, never bodies
or credentials. An observer adds a copy of broker traffic: compare only runs
with matching diagnostic settings, and use unobserved runs for throughput claims.
Broker ACK timing is not fsync latency; a fetch's first response can be a status.

- Fresh password login through first authorized RPC, first-process SDK
  initialization, session resume, and logout.
- Equivalent TypeScript Echo work over Trellis and HTTP, live first-frame
  delivery, ephemeral events, and durable event handling acknowledged by a reply
  event.
- State write/read and provider KV write/read through RPC.
- Operation progress/completion/cancellation, job-backed operations, ten
  competing same-key jobs, and a real object-dependent job retry after an
  upload.
- Verified binary downloads and persisted uploads at configurable sizes.
- Idle live-session counts, post-disconnect observation, per-process CPU,
  RSS/PSS, threads, and file descriptors. Provider, Trellis, NATS, HTTP
  provider, and load generator remain separately attributable.

Each workload verifies returned values, terminal states, or complete-body
hashes. Failures remain in raw samples and cause a nonzero exit. Progress
readiness accepts the current live snapshot as well as new progress events. No
fake runtime, authorization bypass, synthetic failure injection, or silent
skips.

## Results and comparisons

`samples.json` retains individual timings and errors, plus exact workload
resource windows. `resources.jsonl` retains the process timeline.
`metadata.json` records revision, server binary hash, Node/V8 versions,
host/CPU/cgroup limits, load settings, topology, and telemetry
configuration. `source.diff` captures tracked edits; untracked benchmark source
must be retained with the run until committed. `report.md` and `bencher.json`
are generated by `bench:runtime:report`.

Compare matched runs after changing the checkout and rebuilding the server:

```sh
npm run bench:runtime:report -- /tmp/opencode/trellis-perf-candidate /tmp/opencode/trellis-perf-baseline
```

Comparison rejects differing host, JavaScript runtime, resource limits,
or workload configuration. No automatic regression threshold is enabled. Run
several independent repetitions on an otherwise idle host before treating a
difference as a regression.

## Interpretation and current limits

By default HTTP is a **plaintext baseline: no TLS, no authentication, and no
authorization**. It is a lower bound, not a security-equivalent stack. Each
comparison uses the same language on both ends (Node or Rust), loopback,
identity encoding, and no caching. Transfer timings include complete integrity
verification; first payload byte and setup are reported separately for
downloads. Image-sized objects use binary payloads; image decoding and rendering
are not measured.

### Isolating direct streams

Add `--direct-streams` to `--lane=transfer` or `--lane=rust` to restrict the
transfer comparison to generated downloads and uploads into hashing handlers.
This skips object population, storage measurements, raw HTTP file I/O and
mixed workloads. The raw NATS diagnostic still runs separately. Each HTTP
upload streams a single PUT over one HTTP/1.1 connection. Keep-alive permits
reuse between requests. Neither client stripes the body across connections.

Pass `--compare-digest` with `--direct-streams` to alternate two handlers on
the same installation. Both consume the entire upload. `upload-stream`
independently hashes the bytes in the handler. `upload-stream-verified` counts
them, checks the count against the committed metadata and returns the runtime's
verified digest. The caller compares the result against an independently
computed source digest. Only the first handler independently detects a
same-length change between runtime verification and the handler.

For Rust, `--lane=rust --direct-streams --compare-chunks` includes the digest
comparison and adds `upload-stream-chunks`. This handler takes ownership of
each verified chunk. Compare it with `upload-stream-verified`, which reads
through `AsyncRead`. Both count the bytes and return the committed digest.
Their order alternates on successive trials.

For a routed baseline, build the [loopback Go edge](../../paper/experiments/platform/edge/main.go)
with Go 1.24 or newer and pass `--http-edge=/path/to/edge` with
`--http-tls --direct-streams`. It streams one HTTP/1.1 request to a fixed origin
with mutual TLS on both legs. The origin still verifies the original request
signature. The caller checks the returned digest or downloaded body as before.
The proxy reuses the fixture's TLS identities. It has no policy or discovery
service. Workload windows report its CPU under `http-edge` and include that
process in the HTTP server total.

### HTTP transfer modes and security

Both HTTP servers (Node `node:http`/`node:https` and Rust axum/hyper) serve
three transfer modes, so each Trellis workload has an HTTP counterpart with the
same outcome:

| Mode     | Upload                                           | Download                       |
| -------- | ------------------------------------------------ | ------------------------------ |
| `raw`    | local file, closed but not fsynced, then re-read | local file                     |
| `stream` | hashed inline and discarded                      | generated inline, no storage   |
| `store`  | hashed inline into the provider's Object Store   | read from the provider's store |

Store mode connects with the provider's own identity and uses the same `files`
store through the ordinary service store API; it mounts no handlers. Uploads
report two boundaries: **verified** (receiver checked size and digest) and
**durable** (required write completed). Trellis `upload-staged` completes at
the staged commit; `upload-persisted` additionally copies into the service
store and re-reads it. After completion, both providers emit a JSON line
with `event` set to `persisted-upload` in `provider-<index>.stdout.log`.
`copyMs` covers opening the staged body and writing the service object.
`readBackMs` covers opening and independently hashing that object. These
provider intervals exclude Operation completion. Compare them with the
caller's commit-to-completion time without assuming the clocks are aligned.
Exclude warmups and the Node mixed run when summarizing isolated uploads.

`--http-chunk=<bytes>` (default 65536) sets one body chunk policy for both
languages' clients and servers. `--http-tls` generates an ephemeral CA, server
and client certificates, and an Ed25519 request-signing key before measuring.
HTTP then requires mutual TLS and verifies a per-request signature over method,
target, declared length, timestamp and single-use nonce. Integrity comes from
TLS plus an end-to-end digest comparison. Trellis revocation, authority renewal
and brokered per-frame proofs have no HTTP equivalent here.

Trellis `stream;` lanes measure direct delivery: `upload-stream` hashes and
discards in the handler, `upload-stream-store` writes the bytes once into the
service store, and `download-stream` serves generated bytes with declared
metadata. Both lanes probe responsiveness idle and under one concurrent
upload and download of the largest object: Live first frame and an Echo RPC,
30 each at a 50 ms offered interval. The Rust lane's loaded probes are its
first loaded-Live measurement.

The Rust lane also runs the raw Core NATS lower bound, using the testkit's
runtime credentials, so both languages report stream-to-stream, stream-to-store
and complete-workflow rows. Reports add server CPU core-seconds per GiB and the
protocol byte overhead from production Transfer counters.

CPU counters have kernel-tick resolution: short windows can report zero despite
real work. PSS/RSS describe whole processes, not bytes allocated per session.
Post-disconnect retains durable login sessions and allocator caches; it is not a
leak test. Session counts are measured after earlier workloads, not independent
fresh-process cohorts. Idle waits are explicit measurement windows, not
readiness sleeps. Small cohorts omit tail percentiles rather than inventing
precision.

Rust covers RPC and transfers rather than duplicating every TypeScript workload.
Refresh/outage and resource curves currently use native TypeScript connections;
browser covers fresh/resumed WebSocket startup. WAN/mobile hardware, browser
refresh/recovery, high-concurrency capacity limits, additional storage
contention, and image decoding/rendering remain unmeasured. Native process
resource timelines are separated by role, but its exact endpoint CPU window
spans the mixed native workload; do not attribute that whole-window value to
Trellis or HTTP alone.

`--server` selects a prebuilt server and `--keep-workdir` preserves
infrastructure state for diagnosis. Preserved workdirs contain credentials and
must not be published. Setup always registers contract/resource evidence and
consent policy before timing; backend and OS caches are warm. Workload logs and
telemetry can affect results, so keep telemetry settings matched across runs.
