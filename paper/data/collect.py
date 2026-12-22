"""Extract only the published workloads from private runtime output."""
import csv
import json
import sys
from collections import defaultdict
from pathlib import Path
from statistics import median

raw = Path(sys.argv[1])
output = Path(sys.argv[2])
output.mkdir(parents=True, exist_ok=True)


def save(name, columns, rows):
    with (output / name).open("x") as file:
        writer = csv.DictWriter(
            file, columns.split(), extrasaction="ignore", lineterminator="\n"
        )
        writer.writeheader()
        writer.writerows(rows)


def read(path):
    with (raw / path).open() as file:
        return list(csv.DictReader(file))


transfers = []
for sdk in ("rust", "node"):
    for run in range(1, 4):
        path = raw / f"{sdk}-{run}" / "samples.json"
        samples = json.loads(path.read_text())
        if any(row["errors"] for row in samples["summary"]):
            raise ValueError(f"Transfer errors in {path}")
        for row in samples["samples"]:
            if row.get("bytes") != 134217728 or row.get("warmup"):
                continue
            scenario = row["scenario"].removeprefix("rust/")
            if row["transport"] == "nats" and scenario != "windowed-stream-1048576":
                continue
            transfers.append(dict(row, sdk=sdk, run=run, scenario=scenario))
save("transfers.csv", "sdk run transport scenario bytes durationMs", transfers)

for name, suffix, columns, select in [
    ("delivery", "-delivery.csv", "mode index due_ms emit_ms receive_ms end_ms vehicle",
     {"workload": "slow"}),
    ("telemetry", "-telemetry.csv", "path index send_ms receive_ms arrival", {"mode": "paced"}),
]:
    rows = []
    for sdk in ("node", "rust"):
        data = read(sdk + suffix)
        if {row["run"] for row in data} != {"1", "2", "3"}:
            raise ValueError(f"Incomplete {name} series for {sdk}")
        rows.extend(dict(row, sdk=sdk) for row in data if select.items() <= row.items())
    save(name + ".csv", "sdk run " + columns, rows)

for name, suffix, count, levels in [
    ("watch", "-load", "256", ("1", "4", "8", "16")),
    ("long-watch", "-long", "16384", ("1", "16")),
]:
    rows = []
    for sdk in ("node", "rust", "native"):
        grpc = "grpc" if sdk == "rust" else "grpc-pool"
        paths = [grpc, grpc + "-edge", "grpc-single-edge", "grpc-plain-edge", "core", "live"]
        if sdk != "rust":
            paths.append("live-batch")
        expected = {
            (run, path, lanes)
            for run in ("1", "2", "3")
            for path in paths
            for lanes in levels
        }
        phases = defaultdict(list)
        if name == "long-watch":
            for item in read(sdk + suffix + "/streams.csv"):
                key = item["run"], item["path"], item["concurrency"]
                first, last, end = (float(item[col]) for col in ("first_ms", "last_ms", "end_ms"))
                if key not in expected or not 0 < first <= last <= end:
                    raise ValueError(f"Invalid handoff times for {sdk} {key}")
                phases[key].append((first, last - first, end - last, 100 * (last - first) / end))
        for row in read(sdk + suffix + "/windows.csv"):
            key = row["run"], row["path"], row["concurrency"]
            if (key not in expected or row["items_per_stream"] != count
                    or (name == "long-watch" and row["streams"] != row["concurrency"])):
                raise ValueError(f"Invalid {name} window for {sdk} {key}")
            if name == "long-watch":
                if len(phases[key]) != int(row["streams"]):
                    raise ValueError(f"Incomplete handoffs for {sdk} {key}")
                (row["first_median_ms"], row["delivery_median_ms"], row["tail_median_ms"],
                 row["delivery_median_pct"]) = map(median, zip(*phases[key]))
            expected.remove(key)
            rows.append(dict(row, sdk=sdk))
        if expected:
            raise ValueError(f"Incomplete {name} series for {sdk}: {expected}")
    columns = "sdk run path concurrency streams items_per_stream elapsed_s"
    if name == "long-watch":
        columns += " first_median_ms delivery_median_ms tail_median_ms delivery_median_pct caller_ms provider_ms"
    save(name + ".csv", columns, rows)

broadcast = []
for sdk in ("rust", "node"):
    for path in ("core", "broadcast"):
        for installation in range(1, 4):
            source = raw / f"{sdk}-{path}-{installation}.jsonl"
            for line in source.read_text().splitlines():
                row = json.loads(line)
                if (row["language"], row["delivery"]) != (sdk, path):
                    raise ValueError(f"Wrong publisher or delivery path in {source}")
                broadcast.append(dict(row, installation=installation))
save("broadcast.csv",
     "language delivery installation run size period count delivered p95 readerCpuUs frameBytes",
     broadcast)

history = read("history.csv")
storage, queries = [], []
for row in history:
    if row["mode"] == "auto":
        storage.append(dict(row, run=row["trial"].split("-")[-1]))
    elif row["mode"] == "calendar":
        _, publishers, run = row["trial"].split("-")
        queries.append(dict(row, run=run, publishers=publishers))
save("retention.csv", "run day live bytes heap indexes sources brokerBytes", storage)
save("console.csv", "run publishers window live matches rows_median_ms metrics_median_ms", queries)
