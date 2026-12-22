"""Compare alerts with the ground truth the generator kept to itself."""

from __future__ import annotations

import argparse
import collections
import json


def evaluate(alerts: dict, labels_path: str) -> dict:
    fraud, campaigns = {}, collections.defaultdict(list)
    for line in open(labels_path):
        d = json.loads(line)
        fraud[d["txn_id"]] = d["scenario"]
        campaigns[(d["scenario"], d["campaign_id"])].append(d["txn_id"])
    hits = sum(t in fraud for t in alerts)
    blocked = [t for t, v in alerts.items() if v[0] == "BLOCK"]
    per = collections.defaultdict(lambda: [0, 0])
    for (scenario, _), ids in campaigns.items():
        per[scenario][1] += 1
        per[scenario][0] += any(t in alerts for t in ids)
    total = [sum(v[i] for v in per.values()) for i in (0, 1)]
    return {
        "alerts": len(alerts),
        "precision": round(hits / max(len(alerts), 1), 4),
        "block_precision": round(sum(t in fraud for t in blocked) / max(len(blocked), 1), 4),
        "txn_recall": round(hits / max(len(fraud), 1), 4),
        "campaign_recall": round(total[0] / max(total[1], 1), 4),
        "campaigns": {k: {"caught": v[0], "total": v[1]} for k, v in sorted(per.items())},
        "false_alerts_by_reason": dict(collections.Counter(
            r.split(":")[0] for t, v in alerts.items() if t not in fraud for r in v[2])),
    }


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--alerts", default="data/reference_alerts.json")
    ap.add_argument("--labels", default="data/labels.ndjson")
    a = ap.parse_args()
    print(json.dumps(evaluate(json.load(open(a.alerts)), a.labels), indent=2))
