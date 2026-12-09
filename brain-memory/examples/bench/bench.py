#!/usr/bin/env python3
"""Measure the compose stack: journal ingest, extraction progress, search latency.

  bench.py ingest --count 1000 --prefix a --concurrency 8
  bench.py progress                      # job states straight from PostgreSQL
  bench.py search --queries 200 --prefix a --count 1000

Synthetic, deterministic documents (one fact each). Prints raw numbers as JSON.
Standard library only; run from brain-memory/.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
NS = os.environ.get("REMNEXA_BASE", "http://127.0.0.1:8811") + "/v1/namespaces/default"
FIRST = [
    "Amara",
    "Bastien",
    "Chiara",
    "Dmitri",
    "Elif",
    "Farid",
    "Greta",
    "Hiro",
    "Ines",
    "Jonas",
    "Kaveh",
    "Lena",
    "Mateo",
    "Nadia",
    "Oskar",
    "Priya",
]
LAST = ["Okafor", "Lindqvist", "Moreau", "Tanaka", "Novak", "Haddad", "Silva", "Berg"]
CITY = ["Lisbon", "Porto", "Gdansk", "Tallinn", "Lyon", "Turin", "Ghent", "Bergen"]
ITEM = [
    "turbine blades",
    "cold storage units",
    "fibre cable",
    "pallet racks",
    "solar inverters",
    "forklift batteries",
    "steel coils",
    "server racks",
]
KEY = (
    Path(os.environ.get("REMNEXA_KEY_FILE", ROOT / "deploy/secrets/owner.token"))
    .read_text()
    .strip()
)
LOCAL = threading.local()


def document(prefix: str, index: int) -> tuple[str, str]:
    rng = random.Random(f"{prefix}-{index}")
    who = f"{rng.choice(FIRST)} {rng.choice(LAST)}"
    text = (
        f"Order {prefix.upper()}{index:05d}: {who} agreed to deliver "
        f"{rng.randint(2, 900)} {rng.choice(ITEM)} to the {rng.choice(CITY)} depot "
        f"for {rng.randint(1, 500) * 100} EUR."
    )
    return f"{prefix}-{index:05d}", text


def call(method: str, path: str, body: object) -> tuple[str, float]:
    request = urllib.request.Request(
        NS + path,
        method=method,
        data=json.dumps(body).encode(),
        headers={"Authorization": "Bearer " + KEY, "Content-Type": "application/json"},
    )
    started = time.perf_counter()
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            response.read()
            status = str(response.status)
    except urllib.error.HTTPError as error:
        try:
            code = json.loads(error.read()).get("error")
        except ValueError:
            code = "?"
        status = f"{error.code} {code}"
    return status, (time.perf_counter() - started) * 1000


def summary(latencies: list[float]) -> dict[str, float]:
    ordered = sorted(latencies)
    pick = lambda q: ordered[min(len(ordered) - 1, int(q * len(ordered)))]  # noqa: E731
    return {
        "p50_ms": round(statistics.median(ordered), 1),
        "p95_ms": round(pick(0.95), 1),
        "p99_ms": round(pick(0.99), 1),
        "max_ms": round(ordered[-1], 1),
    }


def ingest(count: int, prefix: str, concurrency: int) -> dict[str, object]:
    def one(index: int) -> tuple[int, float]:
        source, text = document(prefix, index)
        return call(
            "PUT",
            f"/journal/{source}",
            {"revision": 1, "text": text, "event_time": "2026-05-01T00:00:00Z"},
        )

    started = time.perf_counter()
    with ThreadPoolExecutor(concurrency) as pool:
        results = list(pool.map(one, range(count)))
    wall = time.perf_counter() - started
    statuses: dict[str, int] = {}
    for status, _ in results:
        statuses[status] = statuses.get(status, 0) + 1
    return {
        "documents": count,
        "concurrency": concurrency,
        "wall_s": round(wall, 2),
        "docs_per_s": round(count / wall, 1),
        "statuses": statuses,
        **summary([ms for _, ms in results]),
    }


def progress() -> dict[str, object]:
    out = subprocess.run(
        [
            "docker",
            "compose",
            "-f",
            str(ROOT / "deploy/compose.yaml"),
            "exec",
            "-T",
            "postgres",
            "psql",
            "-U",
            "postgres",
            "-d",
            "fabric",
            "-Atc",
            "SELECT body->>'state', count(*) FROM brain_memory_projection_v1 "
            "WHERE kind='job' GROUP BY 1; "
            "SELECT 'facts', count(*) FROM brain_memory_projection_v1 "
            "WHERE kind='fact'; "
            "SELECT 'sources', count(*) FROM remnexa_sources_v1",
        ],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    return {line.split("|")[0]: int(line.split("|")[1]) for line in out.split()}


def search(queries: int, prefix: str, count: int) -> dict[str, object]:
    rng = random.Random(7)
    now = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    latencies, hits, failures = [], 0, 0
    for _ in range(queries):
        _, text = document(prefix, rng.randrange(count))
        words = text.split()
        query = (
            f"{words[2]} {words[3]} {words[-6]} {words[-5]}"  # person + city/item words
        )
        request = urllib.request.Request(
            NS + "/search",
            method="POST",
            data=json.dumps({"text": query, "valid_at": now, "known_at": now}).encode(),
            headers={
                "Authorization": "Bearer " + KEY,
                "Content-Type": "application/json",
            },
        )
        started = time.perf_counter()
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                facts = json.loads(response.read())["facts"]
        except urllib.error.HTTPError as error:
            error.read()
            failures += 1
            continue
        latencies.append((time.perf_counter() - started) * 1000)
        hits += bool(facts)
    return {
        "queries": queries,
        "failures": failures,
        "with_hits": hits,
        **summary(latencies),
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=("ingest", "progress", "search"))
    parser.add_argument("--count", type=int, default=1000)
    parser.add_argument("--prefix", default="a")
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--queries", type=int, default=200)
    args = parser.parse_args()
    if args.command == "ingest":
        result: object = ingest(args.count, args.prefix, args.concurrency)
    elif args.command == "progress":
        result = progress()
    else:
        result = search(args.queries, args.prefix, args.count)
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    sys.exit(main())
