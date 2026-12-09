"""MCP server tests: in-memory MCP client against a mocked Remnexa REST API."""

import json
import sys

import httpx
import pytest

pytest.importorskip("mcp", reason="install the [mcp] extra")
pytestmark = pytest.mark.skipif(sys.version_info < (3, 10), reason="mcp needs Python 3.10+")

from mcp.client.client import Client  # noqa: E402

from remnexa import Remnexa  # noqa: E402
from remnexa.mcp_server import build_server  # noqa: E402

FACT = {"facts": [{"claim": {"quote": "Lev owns Project Orion."}, "source": {"identifier": "msg-1"}}],
        "conflicts": [], "insufficient_evidence": False, "degraded": False, "truncated": False}


def make(handler, **kw):
    rx = Remnexa(api_key="application.test", base_url="http://rx.test", namespace="project",
                 max_retries=0, http_client=httpx.Client(transport=httpx.MockTransport(handler)))
    return build_server(rx, **kw)


def text(result):
    return "".join(getattr(c, "text", "") for c in result.content)


@pytest.mark.anyio
async def test_lists_read_only_tools_by_default():
    async with Client(make(lambda r: httpx.Response(200, json={}))) as c:
        tools = {t.name: t for t in (await c.list_tools()).tools}
    assert set(tools) == {"memory_search", "memory_claims", "memory_ask", "memory_recall", "memory_get_source",
                          "memory_history", "memory_jobs", "memory_select_method"}
    assert all(t.annotations.read_only_hint for t in tools.values())


@pytest.mark.anyio
async def test_write_tool_only_when_enabled():
    async with Client(make(lambda r: httpx.Response(200, json={}), allow_write=True)) as c:
        names = {t.name for t in (await c.list_tools()).tools}
    assert "memory_add" in names


@pytest.mark.anyio
async def test_search_hits_pinned_namespace_with_time_cuts():
    seen = {}

    def handler(req: httpx.Request):
        seen["url"] = str(req.url)
        seen["auth"] = req.headers["authorization"]
        seen["body"] = json.loads(req.content)
        return httpx.Response(200, json=FACT)

    async with Client(make(handler)) as c:
        res = await c.call_tool("memory_search", {"query": "Who owns Orion?", "valid_at": "2026-10-25T00:00:00Z"})
    assert not res.is_error
    assert "Lev owns Project Orion." in text(res)
    assert seen["url"] == "http://rx.test/v1/namespaces/project/search"
    assert seen["auth"] == "Bearer application.test"
    assert seen["body"]["valid_at"].startswith("2026-10-25")
    assert seen["body"]["known_at"]  # defaults to now


@pytest.mark.anyio
async def test_api_error_is_tool_error_without_key():
    async with Client(make(lambda r: httpx.Response(403, json={"error": "forbidden"}))) as c:
        res = await c.call_tool("memory_search", {"query": "x"})
    assert res.is_error
    assert "403" in text(res) and "application.test" not in text(res)


@pytest.mark.anyio
async def test_large_results_are_truncated():
    big = {"facts": [{"claim": {"quote": "x" * 500}}] * 100}
    async with Client(make(lambda r: httpx.Response(200, json=big), max_chars=2000)) as c:
        res = await c.call_tool("memory_search", {"query": "x"})
    assert '"truncated": true' in text(res).replace("True", "true")
    assert len(text(res)) < 4000


@pytest.mark.anyio
async def test_add_puts_journal_revision():
    seen = {}

    def handler(req: httpx.Request):
        seen["method"], seen["url"] = req.method, str(req.url)
        return httpx.Response(202, json={"identifier": "job-1", "state": "pending"})

    async with Client(make(handler, allow_write=True)) as c:
        res = await c.call_tool("memory_add", {"source_id": "msg-9", "text": "Maya took over Orion."})
    assert not res.is_error and "job-1" in text(res)
    assert seen == {"method": "PUT", "url": "http://rx.test/v1/namespaces/project/journal/msg-9"}


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.mark.anyio
async def test_claims_tool_and_error_guidance():
    seen = {}

    def handler(req: httpx.Request):
        seen["url"], seen["body"] = str(req.url), json.loads(req.content)
        if seen["body"]["text"] == "deny":
            return httpx.Response(403, json={"error": "memory.denied", "retryable": False,
                                             "agent_action": "ask_operator"})
        return httpx.Response(200, json={"outcome": "known_empty", "hits": [], "channels": ["lexical"],
                                         "nominated": 0, "dropped_by_hydration": 0, "truncated": False})

    async with Client(make(handler)) as c:
        res = await c.call_tool("memory_claims", {"query": "payment", "documents": ["contract"]})
        denied = await c.call_tool("memory_claims", {"query": "deny"})
    assert "known_empty" in text(res)
    assert seen["url"] == "http://rx.test/v1/namespaces/project/content/claims/search"
    assert seen["body"] == {"text": "deny", "limit": 10}
    assert denied.is_error and "agent_action=ask_operator" in text(denied)


@pytest.mark.anyio
async def test_claims_tool_forwards_min_score():
    bodies = []

    def handler(req: httpx.Request):
        bodies.append(json.loads(req.content))
        return httpx.Response(200, json={"outcome": "below_threshold", "hits": [], "channels": ["lexical"],
                                         "nominated": 2, "dropped_by_hydration": 0,
                                         "dropped_by_threshold": 2, "truncated": False})

    async with Client(make(handler)) as c:
        res = await c.call_tool("memory_claims", {"query": "payment", "min_score": 0.02})
    assert "below_threshold" in text(res)
    assert bodies == [{"text": "payment", "limit": 10, "min_score": 0.02}]
