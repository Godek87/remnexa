#!/usr/bin/env python3
"""Smoke check of a running stack.

Steps: health, readiness, ingest → model → cited search → erase.

Usage: deploy/check.py [--base http://127.0.0.1:8811] [--key deploy/secrets/owner.token]
Exit 0 only if every step passed. Standard library only.
"""

import argparse
import json
import sys
import time
import urllib.error
import urllib.request
import uuid
from datetime import UTC, datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent


def call(base: str, key: str, method: str, path: str, body: object = None) -> object:
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(base + path, data=data, method=method)
    request.add_header("Authorization", "Bearer " + key)
    if data is not None:
        request.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            raw = response.read()
    except urllib.error.HTTPError as error:
        raise SystemExit(
            f"FAIL {method} {path}: {error.code} {error.read()[:300]!r}"
        ) from None
    return json.loads(raw) if raw else None


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="http://127.0.0.1:8811")
    parser.add_argument("--key", type=Path, default=HERE / "secrets/owner.token")
    parser.add_argument("--timeout", type=float, default=180)
    args = parser.parse_args()
    key = args.key.read_text().strip()
    ns = "/v1/namespaces/default"

    def step(name: str) -> None:
        print(f"ok  {name}", flush=True)

    with urllib.request.urlopen(args.base + "/health/live", timeout=5) as response:
        assert response.status == 200
    step("live")
    ready = call(args.base, key, "GET", "/health/ready")
    assert isinstance(ready, dict) and ready["status"] == "ready", ready
    step("ready (database role, tables, RLS)")

    source = "check-" + uuid.uuid4().hex[:12]
    text = f"Ilona Varga approved budget {source}."
    job = call(
        args.base,
        key,
        "PUT",
        f"{ns}/journal/{source}",
        {"revision": 1, "text": text, "event_time": "2026-01-15T00:00:00Z"},
    )
    assert isinstance(job, dict)
    step(f"ingest {source} sha256={job['source']['sha256'][:12]}")

    started = time.monotonic()
    state = "pending"
    while time.monotonic() - started < args.timeout:
        jobs = call(args.base, key, "GET", f"{ns}/jobs")
        assert isinstance(jobs, list)
        mine = [j for j in jobs if j["source"]["ref"] == source]
        state = mine[0]["state"] if mine else "missing"
        if state not in {"pending", "running", "missing"}:
            break
        time.sleep(1)
    if state != "completed":
        raise SystemExit(
            f"FAIL extraction state={state} error={mine[0]['error'] if mine else None}"
        )
    usage = mine[0]["usage"] or {}
    step(f"extraction by {usage.get('model')} in {time.monotonic() - started:.1f}s")

    now = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    query = {"text": f"budget {source}", "valid_at": now, "known_at": now}
    found = call(args.base, key, "POST", f"{ns}/search", query)
    assert isinstance(found, dict)
    facts = [f for f in found["facts"] if f["source"]["ref"] == source]
    if not facts or facts[0]["claim"]["quote"] not in text:
        raise SystemExit(f"FAIL search: {json.dumps(found)[:400]}")
    step(f'cited search: "{facts[0]["claim"]["quote"]}"')

    call(args.base, key, "DELETE", f"{ns}/sources/{source}")
    after = call(args.base, key, "POST", f"{ns}/search", query)
    assert isinstance(after, dict)
    if any(f["source"]["ref"] == source for f in after["facts"]):
        raise SystemExit("FAIL erased source still searchable")
    step("erase: source no longer searchable")
    print("PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
