"""Run the rules over a file in plain Python, without Flink.

This is the reference answer. tools/verify_flink.py checks that the Flink job
produces exactly the same alerts.
"""

from __future__ import annotations

import argparse
import collections
import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).parents[1] / "rules"))

from tapguard.model import Rejected, parse  # noqa: E402
from tapguard.rules import Rules, score  # noqa: E402


def replay(path: str, rules: Rules = Rules()):
    states, alerts, counts = {}, {}, collections.Counter()
    with open(path) as f:
        for line in f:
            t = parse(line.rstrip("\n"))
            if isinstance(t, Rejected):
                counts["rejected"] += 1
                continue
            states[t.card_token], v = score(states.get(t.card_token), t, rules)
            counts[v.kind] += 1
            if v.kind == "alert":
                alerts[t.txn_id] = (v.decision, v.score, list(v.reasons))
    return alerts, counts


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default="data/transactions.ndjson")
    ap.add_argument("--out", default="data/reference_alerts.json")
    ap.add_argument("--count-only", action="store_true", help="print only the number of alerts")
    a = ap.parse_args()
    alerts, counts = replay(a.input)
    json.dump(alerts, open(a.out, "w"))
    print(len(alerts) if a.count_only else dict(counts))
