import asyncio
import json
from datetime import datetime, timezone

import httpx
import pytest

import remnexa
from remnexa import AsyncRemnexa, Remnexa, evidence_ref


def make(handler, **kw):
    kw.setdefault("namespace", "project")
    http = httpx.Client(transport=httpx.MockTransport(handler))
    rx = Remnexa("application.test-key", base_url="http://api.test", http_client=http, **kw)
    rx._delay = lambda attempt, response: 0  # no sleeping in tests
    return rx


def test_add_uses_journal_and_bearer():
    seen = {}

    def handler(req):
        seen["method"], seen["url"] = req.method, str(req.url)
        seen["auth"] = req.headers["authorization"]
        seen["body"] = json.loads(req.content)
        return httpx.Response(200, json={"identifier": "job-1", "state": "pending"})

    rx = make(handler)
    job = rx.memory.add("msg-1", "Lev owns Project Orion.", event_time=datetime(2026, 10, 22, tzinfo=timezone.utc))
    assert job["state"] == "pending"
    assert seen["method"] == "PUT"
    assert seen["url"] == "http://api.test/v1/namespaces/project/journal/msg-1"
    assert seen["auth"] == "Bearer application.test-key"
    assert seen["body"] == {"revision": 1, "text": "Lev owns Project Orion.", "event_time": "2026-10-22T00:00:00Z"}


def test_add_without_processing_uses_sources():
    rx = make(lambda req: httpx.Response(200, json={"path": req.url.path}))
    assert rx.memory.add("a", "x", process=False)["path"].endswith("/sources/a")


def test_search_body_and_defaults():
    def handler(req):
        body = json.loads(req.content)
        assert req.url.path == "/v1/namespaces/project/search"
        assert body["text"] == "Who owns Project Orion?"
        assert body["max_items"] == 8 and "semantic" not in body
        assert body["valid_at"].endswith("Z") and body["known_at"].endswith("Z")
        return httpx.Response(200, json={"facts": [], "conflicts": [], "channels": []})

    assert make(handler).memory.search("Who owns Project Orion?", max_items=8)["facts"] == []


def test_ask_wraps_query():
    def handler(req):
        body = json.loads(req.content)
        assert req.url.path.endswith("/remember")
        assert body["query"]["topic"] == "orion" and "valid_at" in body["query"]
        return httpx.Response(200, json={"generation": 1})

    make(handler).memory.ask("Who owns it?", topic="orion")


def test_naive_datetime_rejected():
    rx = make(lambda req: httpx.Response(200, json={}))
    with pytest.raises(ValueError):
        rx.memory.search("x", valid_at=datetime(2026, 1, 1))


def test_path_segments_are_escaped():
    rx = make(lambda req: httpx.Response(200, json={"raw": req.url.raw_path.decode()}))
    assert "/sources/a%2Fb" in rx.sources.get("a/b")["raw"]


@pytest.mark.parametrize("status,cls,body", [
    (401, remnexa.AuthenticationError, {"error": "invalid key"}),
    (403, remnexa.PermissionDeniedError, {"detail": "denied"}),
    (404, remnexa.NotFoundError, {"detail": "missing"}),
    (409, remnexa.ConflictError, {"error": "revision conflict"}),
    (422, remnexa.UnprocessableEntityError, {"detail": [{"msg": "bad"}]}),
    (500, remnexa.InternalServerError, None),
])
def test_errors_mapped(status, cls, body):
    rx = make(lambda req: httpx.Response(status, json=body, headers={"X-Request-ID": "r1"}), max_retries=0)
    with pytest.raises(cls) as info:
        rx.sources.get("a")
    assert info.value.status_code == status and info.value.request_id == "r1"


def test_retries_idempotent_on_503_then_succeeds():
    calls = []

    def handler(req):
        calls.append(1)
        return httpx.Response(503, json={"error": "busy"}) if len(calls) < 3 else httpx.Response(200, json={"ok": True})

    assert make(handler).memory.search("x")["ok"] is True
    assert len(calls) == 3


def test_no_retry_for_non_idempotent_outcomes():
    calls = []

    def handler(req):
        calls.append(1)
        return httpx.Response(503, json={"error": "busy"})

    with pytest.raises(remnexa.ServiceUnavailableError):
        make(handler).outcomes.create(identifier="o", source={}, method_id="m", task="t", actions=[],
                                      conditions=[], result="passed", quote="q")
    assert len(calls) == 1


def test_connection_error_after_retries():
    def handler(req):
        raise httpx.ConnectError("refused")

    with pytest.raises(remnexa.APIConnectionError):
        make(handler, max_retries=1).namespaces.list()


def test_iter_history_follows_cursor():
    pages = {
        None: [{"identifier": "a", "payload": {"revision": 1}}, {"identifier": "b", "payload": {"revision": 2}}],
        "b": [],
    }

    def handler(req):
        assert req.url.params.get("after_revision") in (None, "2")
        return httpx.Response(200, json=pages[req.url.params.get("after_id")])

    assert [e["identifier"] for e in make(handler).iter_history()] == ["a", "b"]


def test_wait_for_job_pages_past_first_page():
    pages = {
        None: [{"identifier": "job-a", "state": "completed"}],
        "job-a": [{"identifier": "job-c", "state": "completed"}],
        "job-c": [],
    }

    def handler(req):
        return httpx.Response(200, json=pages[req.url.params.get("after")])

    assert make(handler).wait_for_job("job-c", timeout=1)["identifier"] == "job-c"


def test_missing_key_and_namespace(monkeypatch):
    monkeypatch.delenv("REMNEXA_API_KEY", raising=False)
    with pytest.raises(remnexa.RemnexaError):
        Remnexa()
    rx = Remnexa("k")
    with pytest.raises(remnexa.RemnexaError):
        rx.memory.search("x")
    assert "k" not in repr(rx)


def test_evidence_ref():
    entry = {"identifier": "msg-1", "payload": {"revision": 2}, "sha256": "a" * 64}
    assert evidence_ref(entry) == {"source": "remnexa-upload", "ref": "msg-1", "revision": "2", "sha256": "a" * 64}


def test_async_client():
    async def main():
        http = httpx.AsyncClient(transport=httpx.MockTransport(lambda req: httpx.Response(200, json={"facts": [1]})))
        async with AsyncRemnexa("k", namespace="p", base_url="http://api.test", http_client=http) as rx:
            return await rx.memory.search("x")

    assert asyncio.run(main())["facts"] == [1]


def test_claims_min_score_is_sent_only_when_set():
    bodies = []

    def handler(req):
        bodies.append(json.loads(req.content))
        return httpx.Response(200, json={"outcome": "below_threshold", "hits": [],
                                         "dropped_by_threshold": 2})

    rx = make(handler)
    rx.claims.search("payment")
    out = rx.claims.search("payment", min_score=0.02)
    assert bodies == [{"text": "payment"}, {"text": "payment", "min_score": 0.02}]
    assert out["outcome"] == "below_threshold"
