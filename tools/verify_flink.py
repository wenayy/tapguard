"""Fail unless the Flink job produced exactly the alerts the Python reference produces.

Compares the decision, score and reasons of every alert, every rejected record
with its reason, the number of late events and the merchant totals.

Files whose name starts with a dot are ignored. Flink renames a file only once
the checkpoint that covers it has completed, so those are not results yet.
"""

from __future__ import annotations

import argparse
import collections
import json
import pathlib
import sys

from replay import replay
from tapguard.model import Rejected, parse


def read(out: pathlib.Path, topic: str) -> list[dict]:
    return [json.loads(line) for f in sorted((out / topic).rglob("*"))
            if f.is_file() and not f.name.startswith(".") for line in open(f)]


def verify(input_path: str, out: pathlib.Path, alerts_only: bool = False) -> list[str]:
    want, counts = replay(input_path)
    rows = read(out, "alerts")
    got = {r["txn_id"]: (r["decision"], r["score"], r["reasons"]) for r in rows}
    problems = []
    twice = [t for t, n in collections.Counter(r["txn_id"] for r in rows).items() if n > 1]
    checks = {
        "alerts written twice": twice,
        "alerts missing": sorted(want.keys() - got.keys()),
        "alerts unexpected": sorted(got.keys() - want.keys()),
        "alerts that differ": [t for t in want.keys() & got.keys() if want[t] != got[t]],
    }
    problems += [f"{name}: {len(ids)}, for example {ids[:3]}" for name, ids in checks.items() if ids]
    print(f"flink alerts: {len(rows)}, reference alerts: {len(want)}")
    if alerts_only:
        return problems
    late = len(read(out, "transactions.late"))
    if late != counts["late"]:
        problems.append(f"transactions.late: {late} records, expected {counts['late']}")
    parsed = (parse(line.rstrip("\n")) for line in open(input_path))
    dead = sorted((r.reason, r.raw) for r in parsed if isinstance(r, Rejected))
    if dead != sorted((r["reason"], r["raw"]) for r in read(out, "transactions.dead")):
        problems.append("transactions.dead: records or reasons differ")
    windows = sum(r["txns"] for r in read(out, "merchant-stats"))
    if windows != counts["ok"] + counts["alert"]:
        problems.append(f"merchant windows hold {windows} transactions, expected {counts['ok'] + counts['alert']}")
    return problems


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default="data/transactions.ndjson")
    ap.add_argument("--output", default="data/out")
    ap.add_argument("--alerts-only", action="store_true")
    a = ap.parse_args()
    found = verify(a.input, pathlib.Path(a.output), a.alerts_only)
    print("\n".join(found) if found else "identical")
    sys.exit(bool(found))
