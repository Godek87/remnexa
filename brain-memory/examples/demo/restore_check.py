#!/usr/bin/env python3
"""Backup/restore check: kept records come back, erased ones must not.

  restore_check.py seed     # journal keep/erase + document keep/erase, processed
  restore_check.py erase    # erase the two *-erase records
  restore_check.py verify --erased yes|no   # what the restored stack must show

Run from brain-memory/ against the compose stack. Exit 0 only on a match.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import sys
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
NS = "http://127.0.0.1:8811/v1/namespaces/default"
JOURNAL = {
    "note-keep": "Omar Haddad leads the Lisbon warehouse audit.",
    "note-erase": "Priya Nair holds the vault access code.",
}
DOCS = {
    "doc-keep": b"The lease for the Porto office ends on 30 June 2027.",
    "doc-erase": b"The settlement with Kestrel Freight is 48000 EUR.",
}


def call(method: str, path: str, body: object = None) -> tuple[int, object]:
    key = (ROOT / "deploy/secrets/owner.token").read_text().strip()
    request = urllib.request.Request(
        NS + path,
        method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Authorization": "Bearer " + key, "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return response.status, json.loads(response.read() or b"null")
    except urllib.error.HTTPError as error:
        return error.code, error.read()[:200].decode()


def ok(method: str, path: str, body: object = None) -> object:
    status, data = call(method, path, body)
    if status >= 300:
        raise SystemExit(f"FAIL {method} {path}: {status} {data}")
    return data


def now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def seed() -> None:
    for source, text in JOURNAL.items():
        ok(
            "PUT",
            f"/journal/{source}",
            {"revision": 1, "text": text, "event_time": "2026-02-01T00:00:00Z"},
        )
    for document, data in DOCS.items():
        digest = hashlib.sha256(data).hexdigest()
        ok(
            "PUT",
            f"/content/assets/{document}",
            {
                "media_type": "text/plain",
                "size": len(data),
                "sha256": digest,
                "objects": [{"kind": "document", "identifier": document}],
                "captured_at": "2026-02-01T00:00:00Z",
            },
        )
        ok(
            "PUT",
            f"/content/assets/{document}/chunks/0",
            {"data_base64": base64.b64encode(data).decode(), "sha256": digest},
        )
        ok("POST", f"/content/assets/{document}/finalize")
    deadline = time.monotonic() + 240
    while time.monotonic() < deadline:
        jobs = ok("GET", "/jobs")
        assert isinstance(jobs, list)
        done = {j["source"]["ref"] for j in jobs if j["state"] == "completed"}
        claims = {d for d in DOCS if found_claim(d)}
        if set(JOURNAL) <= done and claims == set(DOCS):
            print("ok  seeded and processed:", sorted(JOURNAL), sorted(DOCS))
            return
        time.sleep(1)
    raise SystemExit("FAIL processing did not finish")


def found_claim(document: str) -> bool:
    answer = ok(
        "POST",
        "/content/claims/search",
        {"text": DOCS[document].decode(), "documents": [document]},
    )
    assert isinstance(answer, dict)
    return bool(answer["hits"])


def found_fact(source: str) -> bool:
    answer = ok(
        "POST",
        "/search",
        {"text": JOURNAL[source], "valid_at": now(), "known_at": now()},
    )
    assert isinstance(answer, dict)
    return any(f["source"]["ref"] == source for f in answer["facts"])


def erase() -> None:
    ok("DELETE", "/sources/note-erase")
    ok("DELETE", "/content/asset/doc-erase")
    print("ok  erased note-erase and doc-erase")


def verify(erased: bool) -> int:
    state = {
        "note-keep": found_fact("note-keep")
        and call("GET", "/sources/note-keep")[0] == 200,
        "doc-keep": found_claim("doc-keep")
        and call("GET", "/content/assets/doc-keep")[0] == 200,
        "note-erase": found_fact("note-erase")
        or call("GET", "/sources/note-erase")[0] == 200,
        "doc-erase": found_claim("doc-erase")
        or call("GET", "/content/assets/doc-erase")[0] == 200,
    }
    print("visible after restore:", json.dumps(state))
    want = {
        "note-keep": True,
        "doc-keep": True,
        "note-erase": not erased,
        "doc-erase": not erased,
    }
    if state != want:
        print("MISMATCH, expected:", json.dumps(want))
        return 1
    print("PASS")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=("seed", "erase", "verify"))
    parser.add_argument("--erased", choices=("yes", "no"), default="yes")
    args = parser.parse_args()
    if args.command == "seed":
        seed()
    elif args.command == "erase":
        erase()
    else:
        return verify(args.erased == "yes")
    return 0


if __name__ == "__main__":
    sys.exit(main())
