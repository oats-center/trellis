"""Tabulate per-installation measurements from the Event retention study."""
import csv
import json
import sys
from pathlib import Path
from statistics import median

columns = (
    "trial mode daily day window live expired matches bytes heap indexes sources "
    "source_count estimated_dead autovac manual brokerBytes pruneMs"
).split()
indexes = (
    "events_pkey idx_events_event_id idx_events_event_time idx_events_projected_at idx_events_source"
).split()
actions = "rows panels metrics next largest suffix inspect".split()
writer = csv.DictWriter(
    sys.stdout, columns + indexes + [name + "_median_ms" for name in actions], lineterminator="\n"
)
writer.writeheader()
for path in map(Path, sys.argv[1:]):
    for line in path.read_text().splitlines():
        sample = json.loads(line)
        record = {key: sample[key] for key in columns if key in sample}
        record.update(sample["by_index"])
        record["trial"] = path.stem.removeprefix("cycle-")
        if "ms" in sample:
            for action in actions:
                times = sample["ms"][action]
                assert len(times) == 12
                record[action + "_median_ms"] = round(median(times), 4)
        writer.writerow(record)
