"""Print the paper's statistics from the public, credential-free observations."""
import csv
import sys
from collections import defaultdict
from math import ceil
from pathlib import Path
from statistics import median


def grouped(name, *keys):
    groups = defaultdict(list)
    directory = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).parent
    with (directory / (name + ".csv")).open() as source:
        for row in csv.DictReader(source):
            groups[tuple(row[key] for key in keys)].append(row)
    return sorted(groups.items())


def report_runs(groups):
    for key, runs in sorted(groups.items()):
        if len(runs) != 3:
            raise ValueError(f"Expected three installations for {key}")
        print(*key, *(round(median(column), 2) for column in zip(*runs)))


if __name__ == "__main__":
    print("Transfer median ms")
    for key, rows in grouped("transfers", "sdk", "transport", "scenario"):
        if len(rows) != 30:
            raise ValueError(f"Incomplete transfer series for {key}")
        print(*key, round(median(float(r["durationMs"]) for r in rows), 2))

    for workload in ("watch", "long-watch"):
        print(workload, "values/s, median followed by range")
        rates = defaultdict(list)
        for key, rows in grouped(workload, "sdk", "path", "concurrency"):
            for row in rows:
                count = int(row["streams"]) * int(row["items_per_stream"])
                rates[key].append(count / float(row["elapsed_s"]))
        for key, runs in sorted(rates.items()):
            if len(runs) != 3:
                raise ValueError(f"Expected three installations for {key}")
            print(*key, round(median(runs), 2), round(min(runs)), round(max(runs)))

    print("Long Watch first, delivery and tail (ms), delivery share (%), caller and provider CPU (us per reading)")
    for key, rows in grouped("long-watch", "sdk", "path", "concurrency"):
        costs = []
        for row in rows:
            count = int(row["streams"]) * int(row["items_per_stream"])
            costs.append((
                float(row["first_median_ms"]), float(row["delivery_median_ms"]),
                float(row["tail_median_ms"]), float(row["delivery_median_pct"]),
                1000 * float(row["caller_ms"]) / count, 1000 * float(row["provider_ms"]) / count,
            ))
        print(*key, *(round(median(samples), 2) for samples in zip(*costs)))

    for name, kind, start, count in [
        ("delivery", "mode", "due_ms", 200),
        ("telemetry", "path", "send_ms", 100),
    ]:
        print(name, "handoffs and p95 ms among handoffs")
        samples = defaultdict(list)
        for (sdk, path, run), rows in grouped(name, "sdk", kind, "run"):
            if len(rows) != count or len({row["index"] for row in rows}) != count:
                raise ValueError(f"Incomplete inputs for {sdk} {path} run {run}")
            ages = sorted(
                float(row["receive_ms"]) - float(row[start])
                for row in rows if row["receive_ms"]
            )
            samples[sdk, path].append([len(ages), ages[ceil(0.95 * len(ages)) - 1]])
        report_runs(samples)

    print("Broadcast readers: p95 age (ms), reader CPU (us/handoff), signed frame (bytes)")
    fanout = defaultdict(list)
    received = defaultdict(int)
    expected = defaultdict(int)
    for (sdk, path, size, period, installation), rows in grouped(
        "broadcast", "language", "delivery", "size", "period", "installation"
    ):
        key = (sdk, path, size, period)
        if len(rows) != 3 or {r["run"] for r in rows} != {"1", "2", "3"}:
            raise ValueError(f"Incomplete windows for {key} installation {installation}")
        for row in rows:
            received[sdk, path] += int(row["delivered"])
            expected[sdk, path] += int(row["count"]) * int(size)
        fanout[key].append([
            median(float(r["p95"]) for r in rows),
            median(int(r["readerCpuUs"]) / int(r["delivered"]) for r in rows),
            median(float(r["frameBytes"]) for r in rows),
        ])
    if len(fanout) != 16:
        raise ValueError("Incomplete Broadcast comparison")
    report_runs(fanout)
    for key in sorted(received):
        print(*key, received[key], "of", expected[key], "handoffs")

    print("Retention live rows and allocated PostgreSQL growth in MB")
    for (day,), rows in grouped("retention", "day"):
        if int(day) in (90, 180, 450):
            print(day, rows[0]["live"], round(median(int(r["bytes"]) for r in rows) / 1e6, 2))
    print("Console page and metrics RPC medians in ms")
    for key, rows in grouped("console", "publishers", "window"):
        print(*key, *(round(median(float(r[col + "_median_ms"]) for r in rows), 2)
                      for col in ("rows", "metrics")))
