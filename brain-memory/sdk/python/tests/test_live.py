"""Live integration tests against a running Remnexa server.

Skipped unless REMNEXA_LIVE_URL and REMNEXA_LIVE_KEY_FILE are set, e.g.:

    REMNEXA_LIVE_URL=http://127.0.0.1:8812 \
    REMNEXA_LIVE_KEY_FILE=~/remnexa-local/secrets/application.token \
    pytest -q tests/test_live.py

Extraction tests additionally need `remnexa worker` and a local model; set
REMNEXA_LIVE_EXTRACT=1 to run them. Every run uses fresh source IDs.
"""

import asyncio
import os
import uuid
from datetime import datetime, timedelta, timezone

import pytest

import remnexa
from remnexa import AsyncRemnexa, Remnexa, evidence_ref

URL = os.environ.get("REMNEXA_LIVE_URL")
KEY_FILE = os.environ.get("REMNEXA_LIVE_KEY_FILE")
NS = os.environ.get("REMNEXA_LIVE_NAMESPACE", "default")
EXTRACT = os.environ.get("REMNEXA_LIVE_EXTRACT") == "1"

pytestmark = pytest.mark.skipif(not (URL and KEY_FILE), reason="live server not configured")


def _key():
    with open(os.path.expanduser(KEY_FILE)) as f:
        return f.read().strip()


@pytest.fixture(scope="module")
def rx():
    with Remnexa(_key(), base_url=URL, namespace=NS) as client:
        yield client


def _id(prefix):
    return f"{prefix}-{uuid.uuid4().hex[:12]}"


def test_namespaces_lists_default(rx):
    data = rx.namespaces.list()
    assert NS in data["namespaces"]
    assert data["limits"]["source_text_chars_per_event"] == 20000


def test_source_put_replay_conflict_and_revisions(rx):
    sid = _id("live-src")
    first = rx.memory.add(sid, "Lev owns Project Orion.", process=False, event_time="2026-10-22T09:00:00Z")
    assert first["identifier"] == sid
    # identical replay is idempotent
    again = rx.memory.add(sid, "Lev owns Project Orion.", process=False, event_time="2026-10-22T09:00:00Z")
    assert again["sha256"] == first["sha256"]
    # changed text under the same revision -> 409
    with pytest.raises(remnexa.ConflictError) as info:
        rx.memory.add(sid, "Someone else owns it.", process=False, event_time="2026-10-22T09:00:00Z")
    assert info.value.request_id
    # new revision keeps the original
    rx.memory.add(sid, "Lev and Maya co-own Project Orion.", revision=2, process=False,
                  event_time="2026-10-22T09:00:00Z")
    assert rx.sources.get(sid, revision=1)["payload"]["text"] == "Lev owns Project Orion."
    assert rx.sources.get(sid)["payload"]["revision"] == 2
    revisions = [e["payload"]["revision"] for e in rx.iter_history() if e["identifier"] == sid]
    assert revisions == [1, 2]


def test_journal_returns_job(rx):
    job = rx.memory.add(_id("live-job"), "Nora approved the Q3 budget.", event_time="2026-09-01T10:00:00Z")
    assert job["identifier"].startswith("job-")
    assert job["state"] in {"pending", "running", "completed"}
    assert any(j["identifier"] == job["identifier"] for j in _all_jobs(rx))


def _all_jobs(rx):
    after, out = None, []
    while True:
        page = rx.jobs.list(after=after)
        items = page if isinstance(page, list) else page.get("jobs", page.get("items", []))
        if not items:
            return out
        out.extend(items)
        after = items[-1]["identifier"]


def test_delete_then_get_is_404(rx):
    sid = _id("live-del")
    rx.memory.add(sid, "Temporary note.", process=False)
    rx.sources.delete(sid)
    with pytest.raises(remnexa.NotFoundError):
        rx.sources.get(sid)


def test_search_shape_without_facts(rx):
    hits = rx.memory.search("zzz-no-such-thing-" + uuid.uuid4().hex, max_items=3, semantic=False)
    for field in ("facts", "conflicts", "insufficient_evidence", "degraded", "truncated"):
        assert field in hits
    assert hits["facts"] == [] and hits["insufficient_evidence"] is True


def test_future_known_at_is_rejected(rx):
    with pytest.raises(remnexa.UnprocessableEntityError):
        rx.memory.search("x", known_at=datetime.now(timezone.utc) + timedelta(days=2))


def test_invalid_source_id_is_rejected(rx):
    with pytest.raises((remnexa.UnprocessableEntityError, remnexa.NotFoundError)):
        rx.memory.add("bad id!", "x", process=False)


def test_bad_key_is_401():
    with Remnexa("application.wrong", base_url=URL, namespace=NS, max_retries=0) as bad:
        with pytest.raises(remnexa.AuthenticationError):
            bad.namespaces.list()


def test_foreign_namespace_is_denied(rx):
    with pytest.raises((remnexa.PermissionDeniedError, remnexa.NotFoundError)):
        rx.memory.search("x", namespace="not-granted-" + uuid.uuid4().hex[:6])


def test_methods_select_requires_outcome_evidence(rx):
    sid = _id("live-runbook")
    text = "Deploy the API with blue-green rollout. Rollout passed health checks."
    rx.memory.add(sid, text, process=False)
    ref = evidence_ref(rx.sources.get(sid))
    mid = _id("method")
    cond = ["python", _id("cond")]
    rx.methods.create(identifier=mid, source=ref, task="deploy api", plan="blue-green rollout", conditions=cond)
    before = rx.methods.select(cond)
    rx.outcomes.create(identifier=_id("outcome"), source=ref, method_id=mid, task="deploy api",
                       actions=["blue-green rollout"], conditions=cond, result="passed",
                       quote="Rollout passed health checks.")
    after = rx.methods.select(cond)
    assert mid not in str(before.get("selected") or before.get("method") or "")
    assert mid in str(after)


def test_async_client(rx):
    async def main():
        async with AsyncRemnexa(_key(), base_url=URL, namespace=NS) as arx:
            return await arx.namespaces.list()

    assert NS in asyncio.run(main())["namespaces"]


@pytest.mark.skipif(not EXTRACT, reason="set REMNEXA_LIVE_EXTRACT=1 with worker + model running")
def test_extraction_then_quoted_temporal_search(rx):
    tag = uuid.uuid4().hex[:6]
    project = f"Orion{tag}"
    text = f"Since Oct 22, Lev owns Project {project}."
    sid = _id("live-x")
    job = rx.memory.add(sid, text, event_time="2026-10-22T09:00:00Z")
    done = rx.wait_for_job(job["identifier"], timeout=300, poll=2)
    assert done["state"] == "completed", done
    hits = rx.memory.search(f"Who owns Project {project}?", max_items=10)
    ours = [f for f in hits["facts"] if sid in str(f["source"])]
    assert ours, hits  # other sources may match too; ours must be among them
    for fact in ours:
        assert fact["claim"]["quote"] in text  # quotes are exact substrings of the original
    past = rx.memory.search(f"Who owns Project {project}?", valid_at="2026-10-01T00:00:00Z",
                            known_at="2026-10-01T00:00:00Z")
    assert not [f for f in past["facts"] if sid in str(f["source"])]
