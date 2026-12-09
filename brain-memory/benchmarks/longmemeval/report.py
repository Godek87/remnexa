"""Aggregate run.py output: retrieval recall per question type and overall."""

from __future__ import annotations

import json
import sys
from collections import defaultdict

rows = [json.loads(line) for path in sys.argv[1:] for line in open(path)]
scored = [r for r in rows if r["metrics"]]
keys = [
    "session_any@5",
    "session_all@5",
    "session_any@10",
    "session_all@10",
    "turn_any@5",
    "turn_any@10",
]
groups: dict[str, list[dict]] = defaultdict(list)
for r in scored:
    groups[r["question_type"]].append(r)
groups["ALL"] = scored

print(f"{'type':28} {'n':>4} " + " ".join(f"{k:>15}" for k in keys))
for name, items in sorted(groups.items(), key=lambda x: x[0] == "ALL"):
    vals = [sum(i["metrics"][k] for i in items) / len(items) for k in keys]
    print(f"{name:28} {len(items):>4} " + " ".join(f"{v:>15.3f}" for v in vals))

failed = sum(r["jobs"].get("failed", 0) for r in rows)
total = sum(sum(r["jobs"].values()) for r in rows)
secs = sum(r["seconds"]["extract"] for r in rows)
print(
    f"\nquestions={len(rows)} scored={len(scored)} jobs={total} failed_jobs={failed} "
    f"extract={secs / 60:.1f} min ({secs / max(total, 1):.1f} s/job)"
)
