# Rust and Node communication benchmarks

Run the Rust and Node workloads against local services on Linux. The collection
and summary scripts require Python 3.10 or newer. They write the measurements
to a temporary directory so each run can be analyzed independently.

## Running the workloads

Use the [runtime benchmark prerequisites](../../benchmarks/runtime/README.md).
The local testkit needs its PostgreSQL distribution and NATS Server. Set
`TRELLIS_TEST_POSTGRES_DIR` and `TRELLIS_TEST_NATS_BIN` to their absolute
locations if outside the testkit cache. Install Go, Mosquitto, Dapr's
`daprd` executable (1.19.3), iproute2 and util-linux. The paths to the two
daemons can also be set with `MOSQUITTO` and `DAPRD`. The kernel must support
unprivileged user and network namespaces and netem.

Run the following Bash blocks from the repository root in one shell.
Keep raw output private. Runtime directories can contain credentials.

```bash
set -euo pipefail
out=$(mktemp -d)
p=paper/experiments/control
q=paper/experiments/platform
npm ci
npm ci --prefix "$p"
npm ci --prefix "$q"
cargo xtask install
cargo build --release --locked -p trellis-server -p trellis-cli
cargo build --release --locked --target-dir target --manifest-path benchmarks/runtime/native/Cargo.toml
cargo build --release --locked --target-dir target --manifest-path "$p/rust/Cargo.toml" --features platform,retention --bins
(cd "$q/retention" && ../../../../target/release/trellis install)
go build -o "$out/edge" "$q/edge/main.go"
export TRELLIS_TEST_SERVER_BIN="$PWD/target/release/trellis-server"
export CONTROL_GRPC_EDGE="$out/edge" CONTROL_TOKIO=5
run_on_loopback() {
  unshare --user --map-current-user --keep-caps --net sh -ec '
    ip link set lo up
    ip addr add 10.21.0.1/32 dev lo
    export DAPR_HOST_IP=127.0.0.1
    exec "$@"
  ' sh "$@"
}
```

### Broadcast interoperability

Run `run_on_loopback node "$q/broadcast-check.mjs"` to publish from Node and
observe with Rust and Node. This exercise checks that a Broadcast reaches
current readers outside JetStream, duplicate and altered frames do not replace a
valid reading, and fresh listeners accept a replacement publisher after
revocation. For an independent connection and subscription workload, run
`bash "$q/run-observers.sh" rust "$out/setup.jsonl" setup`. Use `node` for a
Node provider. These functional checks are separate from the timed comparisons.

### Broadcast to multiple displays

For this comparison the native command is
`cargo build --release --locked --target-dir target --manifest-path "$p/rust/Cargo.toml" --bin survey-observers`.
Use a fresh installation per SDK, path and repetition. Each reader has its
own process, TLS connection and subscription. One publisher and all readers
use the same SDK. The signed Core NATS control pins the publisher's public key
and checks the subject, sequence and body. Broadcast also checks the publisher's
Trellis authority. Each group shares one reader identity on the Trellis path.

At one and then 32 readers, eight warmup messages establish the signed frame
size and check that only one copy travels from the publisher for each reading.
Three pairs of windows follow. Each pair schedules 40 positions 50 ms apart
and then 64 at a common deadline. Age runs from that deadline through
verification and decoding. The harness checks every sequence and fails on a
missing delivery. Each CSV row records one window. `size` counts readers,
`period` gives milliseconds between scheduled positions (zero for a burst),
`count` counts publications and `delivered` counts handoffs. `p95` is the
nearest-rank age in ms across the handoffs. `readerCpuUs` sums process CPU
over the window, including background activity and measurement overhead.
`frameBytes` measures the signed payload, excluding subject and transport
overhead. The summary takes medians across windows within an installation,
then across installations.

```bash
for run in 1 2 3; do
  modes="broadcast core"
  if [ "$run" = 2 ]; then modes="core broadcast"; fi
  for sdk in rust node; do
    for mode in $modes; do
      bash "$q/run-observers.sh" "$sdk" "$out/$sdk-$mode-$run.jsonl" "$mode" fanout
    done
  done
done
```

### Observations and telemetry

Each short Watch path warms for one second before a two-second window. The proxy
uses mutual TLS on each leg. For delivery, the wrapper creates a separate
namespace and adds 10 ms on each loopback traversal after setup.

```bash
paths=(grpc-pool grpc-pool-edge grpc-single-edge grpc-plain-edge core live live-batch)
run_on_loopback target/release/trellis-signed-control load "$out/rust-load" 2 3
run_on_loopback node "$p/load.mjs" "$out/node-load" 2 3 "${paths[@]}"
for sdk in rust node; do
  run_on_loopback node "$q/telemetry.mjs" "$out/$sdk-telemetry.csv" 3 "$sdk"
  bash "$q/run-delivery.sh" "$sdk" 3 10 "$out/$sdk-delivery.csv"
done
```

For wire counts, run
`run_on_loopback target/release/trellis-signed-control load "$out/rust-wire" gaps 3`.
The Node load command already records a separate trace per installation.
Count rows of type `data` per run in each `traces.csv`. Each row represents
a signed publication and can contain multiple readings.

For a long observation, use 16,384 ready readings of 128 bytes. Each
installation warms one Watch per path and measures one complete Watch per lane at
one and sixteen concurrent observations. The fixed work replaces the timed
loop. Rotate the paths across installations and alternate
which concurrency goes first.

In the CSVs, `grpc` (Rust) and `grpc-pool` (Node) are direct, grouped gRPC.
The `-edge` suffix adds the proxy. `grpc-plain-edge` sends one reading per
response with no application signature on responses. `grpc-single-edge` signs
each reading. All gRPC requests are signed. `core` is grouped, signed Core
NATS over TLS. `live` consumes readings individually. `live-batch` consumes
the same publications with the Node batch iterator. The default Node run
uses WebAssembly verification and Node crypto signing. The native run uses
the Rust add-on for response signing and verification on all signed paths.
It also verifies incoming Live session requests, including credit. The
gRPC and Core NATS providers check opening requests with Node crypto.

For each Watch, measure time to its first checked reading, delivery from
first to last reading, and the tail from last reading to iterator completion.
The tail excludes subsequent cleanup. Divide delivery time by that Watch's
total elapsed time to get its delivery share. For each concurrency level,
report the median of each measure within an installation, then the median
across installations.
Endpoint CPU sums the threads in each process, excluding the broker and proxy.
Divide by the number of readings in the completed window.

```bash
CONTROL_LONG_WATCH=1 run_on_loopback target/release/trellis-signed-control load "$out/rust-long" 2 3
CONTROL_LONG_WATCH=1 run_on_loopback node "$p/load.mjs" "$out/node-long" 2 3 "${paths[@]}"
npm run build:native --workspace @oatscenter/trellis-verifier
TRELLIS_LIVE_SIGNER=native TRELLIS_VERIFIER=native run_on_loopback node "$p/load.mjs" "$out/native-load" 2 3 "${paths[@]}"
CONTROL_LONG_WATCH=1 TRELLIS_LIVE_SIGNER=native TRELLIS_VERIFIER=native run_on_loopback node "$p/load.mjs" "$out/native-long" 2 3 "${paths[@]}"
```

### Direct transfers

Each installation runs two warmups and ten timed transfers per path.
The Rust chunk option includes both stream and chunk readers. The comparison
with a handler that hashes its input separately uses the same wire proofs.

```bash
for run in 1 2 3; do
  for sdk in rust node; do
    lane=transfer
    comparison=--compare-digest
    if [[ $sdk == rust ]]; then lane=rust; comparison=--compare-chunks; fi
    run_on_loopback node benchmarks/runtime/run.ts --lane="$lane" \
      --server="$TRELLIS_TEST_SERVER_BIN" --rust-bin=target/release/trellis-performance \
      --direct-streams --http-tls --http-edge="$out/edge" --http-chunk=262144 \
      "$comparison" --samples=10 --warmups=2 --sizes=134217728 --sessions=1 \
      --calls=10 --idle-seconds=1 --output="$out/$sdk-$run"
  done
done
```

### Retention and Console

Use disposable local testkit databases. A simulated day groups 200 real
publications. The workload prunes each expired cohort and explicitly purges
its broker prefix. Autovacuum wakes every second. The calendar workload
uses synthetic metadata alongside 100 real publications and measures queries
separately. The publisher count refers to synthetic publishers.

```bash
for run in 1 2 3; do
  run_on_loopback node "$q/event-retention.mjs" "$out/cycle-auto-$run.jsonl" \
    auto 200 450 target/release/survey-retention
  for publishers in 1 1000; do
    run_on_loopback env CALENDAR_PUBLISHERS="$publishers" node "$q/event-retention.mjs" \
      "$out/cycle-calendar-$publishers-$run.jsonl" calendar 12000 90 target/release/survey-retention
  done
done
python3 "$q/summarize-retention.py" "$out"/cycle-*.jsonl > "$out/history.csv"
python3 paper/data/collect.py "$out" "$out/data"
python3 paper/data/summarize.py "$out/data"
```
