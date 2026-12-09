#!/usr/bin/env python3
"""Vector channel on the live local embedding model, and erasure of its vectors.

Needs the compose stack (deploy/up.sh) with REMNEXA_EMBEDDING_MODEL set (default
nomic-embed-text, pulled in host Ollama). Run from brain-memory/:
  python3 examples/demo/vectors_check.py
Steps: upload a document → claims extracted and embedded → a synonym query with
no shared words is found by the vector signal only → erase → claims and vector
mappings gone at once, backend vectors queued → sweep deletes them physically.
"""

from __future__ import annotations

import base64
import hashlib
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ["docker", "compose", "-f", str(ROOT / "deploy/compose.yaml")]
BASE = "http://127.0.0.1:8811/v1/namespaces/default/content"
TEXT = (
    b"The supplier must deliver all spare parts within ten business days. "
    b"Late deliveries incur a penalty of two percent per week."
)
SYNONYM = "replacement components arrive"  # no word in common with the first claim
SWEEP = """
from pathlib import Path
from brain_data.infrastructure.secret_store import FileSecretStore
from brain_memory.interfaces.config import load_config
from brain_memory.interfaces.runtime import CustomerRuntime
d = Path("/data/remnexa")
rt = CustomerRuntime(load_config(d / "config.json"), FileSecretStore(d / "secrets"))
print(rt.claim_vectors(rt.config.namespaces["default"]).sweep(grace_seconds=0))
"""


def fail(message: str) -> None:
    print(f"FAIL {message}", file=sys.stderr)
    raise SystemExit(1)


def call(key: str, method: str, path: str, body: object = None) -> dict:
    request = urllib.request.Request(
        BASE + path,
        method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Authorization": "Bearer " + key, "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return json.loads(response.read() or b"{}")
    except urllib.error.HTTPError as error:
        fail(f"{method} {path}: {error.code} {error.read()[:300]!r}")
        raise


def sql(query: str) -> str:
    return subprocess.run(
        [
            *COMPOSE,
            "exec",
            "-T",
            "postgres",
            "psql",
            "-U",
            "postgres",
            "-d",
            "fabric",
            "-Atc",
            query,
        ],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def counts(document: str) -> dict[str, int]:
    backend = sql(
        "SELECT tablename FROM pg_tables WHERE tablename LIKE 'remnexa_claimvec_%'"
    )
    where = f"WHERE document_id='{document}'"  # generated id, not user input
    row = sql(
        f"SELECT (SELECT count(*) FROM remnexa_claim_v1 {where}),"  # noqa: S608
        f"(SELECT count(*) FROM remnexa_claim_vector_v1 {where}),"
        # The pgvector table appears with the first embedding.
        f"({f'SELECT count(*) FROM {backend}' if backend else 'SELECT 0'}),"  # noqa: S608
        "(SELECT count(*) FROM remnexa_claim_vector_outbox_v1)"
    )
    claims, mapped, stored, queued = (int(x) for x in row.split("|"))
    return {"claims": claims, "mapped": mapped, "backend": stored, "outbox": queued}


def main() -> int:
    key = (ROOT / "deploy/secrets/owner.token").read_text().strip()
    document = "sla-" + uuid.uuid4().hex[:8]
    digest = hashlib.sha256(TEXT).hexdigest()
    before = counts(document)
    call(
        key,
        "PUT",
        f"/assets/{document}",
        {
            "media_type": "text/plain",
            "size": len(TEXT),
            "sha256": digest,
            "objects": [{"kind": "document", "identifier": document}],
            "captured_at": "2026-11-01T00:00:00Z",
        },
    )
    call(
        key,
        "PUT",
        f"/assets/{document}/chunks/0",
        {"data_base64": base64.b64encode(TEXT).decode(), "sha256": digest},
    )
    call(key, "POST", f"/assets/{document}/finalize")
    started = time.monotonic()
    while time.monotonic() - started < 240:
        now = counts(document)
        if now["claims"] and now["mapped"] == now["claims"]:
            break
        time.sleep(1)
    else:
        fail(f"claims/embeddings not ready: {counts(document)}")
    print(f"ok  extracted+embedded in {time.monotonic() - started:.1f}s: {now}")

    answer = call(
        key, "POST", "/claims/search", {"text": SYNONYM, "documents": [document]}
    )
    vector_only = [
        h
        for h in answer["hits"]
        if h["signals"] == {"vector": 1} and "spare parts" in h["text"]
    ]
    if not vector_only:
        fail(f"synonym not found by the vector channel: {json.dumps(answer)[:400]}")
    print(
        f"ok  '{SYNONYM}' → \"{vector_only[0]['text']}\""
        f" via {vector_only[0]['signals']}"
    )

    erased = call(key, "DELETE", f"/asset/{document}")
    after = counts(document)
    if after["claims"] or after["mapped"]:
        fail(f"claims or vector mappings survived erasure: {after}")
    if call(key, "POST", "/claims/search", {"text": SYNONYM, "documents": [document]})[
        "hits"
    ]:
        fail("erased document still searchable")
    print(
        f"ok  erase {erased.get('status')}: {after} (backend vectors queued for sweep)"
    )

    swept = subprocess.run(
        [*COMPOSE, "exec", "-T", "claims", "python", "-c", SWEEP],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    final = counts(document)
    if final["backend"] != before["backend"] or final["outbox"]:
        fail(f"vectors not physically removed: {final}")
    print(f"ok  sweep removed {swept} vectors: {final}")
    print("PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
