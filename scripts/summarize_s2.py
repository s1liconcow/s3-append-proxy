#!/usr/bin/env python3
"""Check a full --direct --rustfs comparison and regenerate its Markdown tables."""
import argparse
import json
import math
from collections import defaultdict
from pathlib import Path
from statistics import median

from compare_s2 import CASES

LABELS = {
    "serial": "1 stream, 64 B",
    "fanout": "32 streams, 64 B",
    "4k": "32 streams, 4 KiB",
    "batch": "16 streams, 32 × 256 B",
    "50ms": "32 streams, 64 B, 50 ms",
}
NAMES = {"direct": "Direct", "proxy": "Shared WAL", "s2": "S2 Lite"}


def validate(data, rounds):
    if rounds < 1 or data["smoke"] or data.get("storage_filesystem") in (
            None, "", "docker", "tmpfs", "ramfs", "devtmpfs"):
        raise ValueError("use the full native RustFS run on a disk volume")
    groups = defaultdict(list)
    expected = {(case, engine) for case in CASES for engine in NAMES
                if engine != "direct" or case not in ("batch", "50ms")}
    for row in data["trials"]:
        case, engine = row["case"], row["engine"]
        streams, size, batch, count = CASES[case]
        measured = streams * batch * count
        gate = case == "serial" and row["repeat"] == 1
        period = None if engine == "direct" else (50 if case == "50ms" else 5)
        if (not row["storage_restarted"] or row["gate"] != gate
                or row["flush_ms"] != period or row["storage"]["PUT"] < 1
                or (row["streams"], row["bytes"], row["batch"]) != (streams, size, batch)
                or row["records"] != measured or row["seconds"] <= 0
                or row["verified"] != measured + streams * batch + 2 * int(gate)
                or not math.isclose(row["records_s"], measured / row["seconds"])
                or not 0 <= row["p50_ms"] <= row["p95_ms"] <= row["p99_ms"]):
            raise ValueError(f"invalid {case} trial for {engine}, round {row['repeat']}")
        groups[case, engine].append(row)
    if groups.keys() != expected or any(
            [r["repeat"] for r in rows] != list(range(1, rounds + 1)) for rows in groups.values()):
        raise ValueError("missing, duplicate or out-of-order trials")
    return groups


def tables(groups):
    rates, latencies = [], []
    for case, label in LABELS.items():
        medians = {}
        for engine, name in NAMES.items():
            rows = groups.get((case, engine))
            if not rows:
                continue
            throughputs = [row["records_s"] for row in rows]
            medians[engine] = median(throughputs)
            span = f"{min(throughputs):,.0f} - {max(throughputs):,.0f}"
            times = [f"{median(r[p] for r in rows):.1f}" for p in ("p50_ms", "p95_ms", "p99_ms")]
            puts = median(r["storage"]["PUT"] for r in rows)
            upload = median(r["storage"]["request_bytes"] / r["records"] for r in rows)
            latencies.append([label, name, span, *times, f"{puts:,.0f}", f"{upload:,.0f}"])
        delta = 100 * (medians["proxy"] / medians["s2"] - 1)
        a, b = groups[case, "proxy"], groups[case, "s2"]
        wins = sum(x["records_s"] > y["records_s"] for x, y in zip(a, b, strict=True))
        values = [f"{medians[k]:,.0f}" if k in medians else "n/a" for k in NAMES]
        rates.append([label, *values, f"{delta:+.1f}%", f"{wins}/{len(a)}"])
    return rates, latencies


def markdown(rows):
    return "\n".join("| " + " | ".join(row) + " |" for row in rows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    parser.add_argument("--rounds", type=int, default=3)
    args = parser.parse_args()
    data = json.loads(args.results.read_text())
    rates, latencies = tables(validate(data, args.rounds))
    trials = data["trials"]
    print(f"{len(trials)} trials, {sum(t['records'] for t in trials):,} timed, "
          f"{sum(t['verified'] for t in trials):,} verified on {data['storage_filesystem']}.\n")
    print("| Workload | Direct | Shared WAL | S2 Lite | WAL vs S2 | WAL wins |")
    print("| --- | ---: | ---: | ---: | ---: | ---: |")
    print(markdown(rates))
    print("\n| Workload | Server | Range in records/s | p50 | p95 | p99 | PUTs per trial | Request B/record |")
    print("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |")
    print(markdown(latencies))
