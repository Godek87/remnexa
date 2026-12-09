"""Sync and async Remnexa clients over the REST /v1 API."""

from __future__ import annotations

import asyncio
import os
import random
import time
from datetime import datetime, timezone
from typing import Any, AsyncIterator, Dict, Iterator, List, Optional, Sequence, Union
from urllib.parse import quote

import httpx

from ._version import __version__
from .errors import APIConnectionError, APIStatusError, RemnexaError, error_for

DEFAULT_BASE_URL = "http://127.0.0.1:8811"
DEFAULT_TIMEOUT = 30.0
DEFAULT_MAX_RETRIES = 3
RETRY_STATUSES = frozenset({408, 429, 502, 503, 504})

Time = Union[datetime, str, None]
JSON = Dict[str, Any]


def _ts(value: Time) -> str:
    """Return an ISO-8601 UTC timestamp; the API rejects naive times."""
    if value is None:
        value = datetime.now(timezone.utc)
    if isinstance(value, str):
        return value
    if value.tzinfo is None:
        raise ValueError("datetime must be timezone-aware (e.g. tzinfo=timezone.utc)")
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _seg(value: str) -> str:
    return quote(str(value), safe="")


def _drop_none(data: JSON) -> JSON:
    return {k: v for k, v in data.items() if v is not None}


class _Base:
    def __init__(
        self,
        *,
        api_key: Optional[str],
        base_url: Optional[str],
        namespace: Optional[str],
        timeout: float,
        max_retries: int,
    ) -> None:
        key = api_key or os.environ.get("REMNEXA_API_KEY")
        if not key:
            raise RemnexaError(
                "No API key. Pass api_key=... or set REMNEXA_API_KEY. "
                "Keys are issued by your Remnexa operator; keep them server-side."
            )
        self.api_key = key
        self.base_url = (base_url or os.environ.get("REMNEXA_BASE_URL") or DEFAULT_BASE_URL).rstrip("/")
        self.namespace = namespace or os.environ.get("REMNEXA_NAMESPACE")
        self.timeout = timeout
        self.max_retries = max_retries
        self._headers = {
            "Authorization": f"Bearer {key}",
            "Accept": "application/json",
            "User-Agent": f"remnexa-python/{__version__}",
        }
        self.memory = Memory(self)
        self.sources = Sources(self)
        self.jobs = Jobs(self)
        self.methods = Methods(self)
        self.outcomes = Outcomes(self)
        self.resolutions = Resolutions(self)
        self.namespaces = Namespaces(self)
        self.claims = Claims(self)

    def __repr__(self) -> str:  # never print the key
        return f"{type(self).__name__}(base_url={self.base_url!r}, namespace={self.namespace!r})"

    def _ns(self, namespace: Optional[str]) -> str:
        ns = namespace or self.namespace
        if not ns:
            raise RemnexaError("No namespace. Pass namespace=... to the client or the call.")
        return f"/v1/namespaces/{_seg(ns)}"

    def _delay(self, attempt: int, response: Optional[httpx.Response]) -> float:
        if response is not None:
            header = response.headers.get("Retry-After")
            if header:
                try:
                    return min(float(header), 60.0)
                except ValueError:
                    pass
        return min(0.5 * 2**attempt, 8.0) * (0.5 + random.random() / 2)

    @staticmethod
    def _parse(response: httpx.Response) -> Any:
        try:
            body: Any = response.json() if response.content else None
        except ValueError:
            body = response.text
        if response.is_success:
            return body
        raise error_for(response.status_code, body, response.headers.get("X-Request-ID"))

    def _should_retry(self, attempt: int, idempotent: bool, status: Optional[int]) -> bool:
        if attempt >= self.max_retries or not idempotent:
            return False
        return status is None or status in RETRY_STATUSES

    def _request(self, method: str, path: str, *, json: Any = None, params: Optional[JSON] = None, idempotent: bool = True) -> Any:
        raise NotImplementedError


class Remnexa(_Base):
    """Synchronous client.

    >>> rx = Remnexa(api_key="...", namespace="project")
    >>> rx.memory.add("msg-1", "Lev owns Project Orion.")
    >>> rx.memory.search("Who owns Project Orion?")
    """

    def __init__(
        self,
        api_key: Optional[str] = None,
        *,
        base_url: Optional[str] = None,
        namespace: Optional[str] = None,
        timeout: float = DEFAULT_TIMEOUT,
        max_retries: int = DEFAULT_MAX_RETRIES,
        http_client: Optional[httpx.Client] = None,
    ) -> None:
        super().__init__(api_key=api_key, base_url=base_url, namespace=namespace, timeout=timeout, max_retries=max_retries)
        self._http = http_client or httpx.Client(timeout=timeout)

    def close(self) -> None:
        self._http.close()

    def __enter__(self) -> Remnexa:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _request(self, method: str, path: str, *, json: Any = None, params: Optional[JSON] = None, idempotent: bool = True) -> Any:
        attempt = 0
        while True:
            response: Optional[httpx.Response] = None
            try:
                response = self._http.request(
                    method, self.base_url + path, json=json,
                    params=_drop_none(params or {}) or None, headers=self._headers,
                )
            except httpx.TransportError as exc:
                if not self._should_retry(attempt, idempotent, None):
                    raise APIConnectionError(str(exc) or type(exc).__name__) from exc
            else:
                if response.is_success or not self._should_retry(attempt, idempotent, response.status_code):
                    return self._parse(response)
            time.sleep(self._delay(attempt, response))
            attempt += 1

    def iter_history(self, *, namespace: Optional[str] = None) -> Iterator[JSON]:
        """Yield every source revision, following the after_id/after_revision cursor."""
        after_id: Optional[str] = None
        after_rev: Optional[int] = None
        while True:
            page = self.sources.history(after_id=after_id, after_revision=after_rev, namespace=namespace)
            if not page:
                return
            yield from page
            after_id, after_rev = page[-1]["identifier"], page[-1]["payload"]["revision"]

    def _scan_job(self, job_id: str, namespace: Optional[str]) -> Optional[JSON]:
        # /jobs is ordered by ID; rescan from page one so state updates are visible.
        after: Optional[str] = None
        while True:
            page = self.jobs.list(after=after, namespace=namespace)
            found, after = _find_job(page, job_id)
            if found is not None or after is None:
                return found

    def wait_for_job(self, job_id: str, *, timeout: float = 120.0, poll: float = 1.0, namespace: Optional[str] = None) -> JSON:
        """Poll /jobs until the job leaves pending/running (rescans from page one)."""
        deadline = time.monotonic() + timeout
        while True:
            job = self._scan_job(job_id, namespace)
            if job and job.get("state") not in ("pending", "running"):
                return job
            if time.monotonic() > deadline:
                raise RemnexaError(f"Job {job_id} not finished after {timeout}s")
            time.sleep(poll)


class AsyncRemnexa(_Base):
    """Asynchronous client with the same resources as :class:`Remnexa`."""

    def __init__(
        self,
        api_key: Optional[str] = None,
        *,
        base_url: Optional[str] = None,
        namespace: Optional[str] = None,
        timeout: float = DEFAULT_TIMEOUT,
        max_retries: int = DEFAULT_MAX_RETRIES,
        http_client: Optional[httpx.AsyncClient] = None,
    ) -> None:
        super().__init__(api_key=api_key, base_url=base_url, namespace=namespace, timeout=timeout, max_retries=max_retries)
        self._http = http_client or httpx.AsyncClient(timeout=timeout)

    async def close(self) -> None:
        await self._http.aclose()

    async def __aenter__(self) -> AsyncRemnexa:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def _request(self, method: str, path: str, *, json: Any = None, params: Optional[JSON] = None, idempotent: bool = True) -> Any:  # type: ignore[override]
        attempt = 0
        while True:
            response: Optional[httpx.Response] = None
            try:
                response = await self._http.request(
                    method, self.base_url + path, json=json,
                    params=_drop_none(params or {}) or None, headers=self._headers,
                )
            except httpx.TransportError as exc:
                if not self._should_retry(attempt, idempotent, None):
                    raise APIConnectionError(str(exc) or type(exc).__name__) from exc
            else:
                if response.is_success or not self._should_retry(attempt, idempotent, response.status_code):
                    return self._parse(response)
            await asyncio.sleep(self._delay(attempt, response))
            attempt += 1

    async def iter_history(self, *, namespace: Optional[str] = None) -> AsyncIterator[JSON]:
        after_id: Optional[str] = None
        after_rev: Optional[int] = None
        while True:
            page = await self.sources.history(after_id=after_id, after_revision=after_rev, namespace=namespace)
            if not page:
                return
            for item in page:
                yield item
            after_id, after_rev = page[-1]["identifier"], page[-1]["payload"]["revision"]

    async def _scan_job(self, job_id: str, namespace: Optional[str]) -> Optional[JSON]:
        after: Optional[str] = None
        while True:
            page = await self.jobs.list(after=after, namespace=namespace)
            found, after = _find_job(page, job_id)
            if found is not None or after is None:
                return found

    async def wait_for_job(self, job_id: str, *, timeout: float = 120.0, poll: float = 1.0, namespace: Optional[str] = None) -> JSON:
        deadline = time.monotonic() + timeout
        while True:
            job = await self._scan_job(job_id, namespace)
            if job and job.get("state") not in ("pending", "running"):
                return job
            if time.monotonic() > deadline:
                raise RemnexaError(f"Job {job_id} not finished after {timeout}s")
            await asyncio.sleep(poll)


def _find_job(page: Any, job_id: str) -> "tuple[Optional[JSON], Optional[str]]":
    """Return (job, None) if found, (None, next_cursor) to keep paging, (None, None) to stop."""
    items = page or []
    for job in items:
        ident = job.get("identifier") or job.get("id")
        if ident == job_id:
            return job, None
        if isinstance(ident, str) and ident > job_id:
            return None, None  # ID-ordered: passed the spot where it would be
    return None, (items[-1].get("identifier") if items else None)


# ---------------------------------------------------------------- resources
# Each method returns the parsed JSON (sync client) or an awaitable (async client).


class _Resource:
    def __init__(self, client: _Base) -> None:
        self._c = client


class Memory(_Resource):
    """Write sources for extraction, then search/ask/recall with time cuts."""

    def add(self, source_id: str, text: str, *, revision: int = 1, event_time: Time = None,
            process: bool = True, namespace: Optional[str] = None) -> Any:
        """Store an original revision.

        process=True uses /journal (queues extraction, returns a Job) so facts become
        searchable; process=False uses /sources (original only, returns SourceEntry).
        Retrying the identical payload is safe; changing it under the same revision is 409.
        """
        route = "journal" if process else "sources"
        body = {"revision": revision, "text": text, "event_time": _ts(event_time)}
        return self._c._request("PUT", f"{self._c._ns(namespace)}/{route}/{_seg(source_id)}", json=body)

    def search(self, text: str, *, valid_at: Time = None, known_at: Time = None,
               max_items: Optional[int] = None, max_chars: Optional[int] = None,
               semantic: Optional[bool] = None, graph_hops: Optional[int] = None,
               namespace: Optional[str] = None) -> Any:
        """Quoted temporal search over extracted facts. Returns JournalReadout."""
        body = _drop_none({
            "text": text, "valid_at": _ts(valid_at), "known_at": _ts(known_at),
            "max_items": max_items, "max_chars": max_chars, "semantic": semantic, "graph_hops": graph_hops,
        })
        return self._c._request("POST", f"{self._c._ns(namespace)}/search", json=body)

    def ask(self, text: str, *, valid_at: Time = None, known_at: Time = None,
            graph_hops: Optional[int] = None, max_nodes: Optional[int] = None,
            namespace: Optional[str] = None, **query: Any) -> Any:
        """Question over curated memory (POST /remember). Returns MemoryReadout."""
        body = _drop_none({
            "text": text,
            "query": {"valid_at": _ts(valid_at), "known_at": _ts(known_at), **query},
            "graph_hops": graph_hops, "max_nodes": max_nodes,
        })
        return self._c._request("POST", f"{self._c._ns(namespace)}/remember", json=body)

    def recall(self, *, valid_at: Time = None, known_at: Time = None, topic: Optional[str] = None,
               kinds: Optional[Sequence[str]] = None, max_items: Optional[int] = None,
               max_chars: Optional[int] = None, namespace: Optional[str] = None, **extra: Any) -> Any:
        """Bounded structured context package (POST /recall). Returns MemoryContext."""
        body = _drop_none({
            "valid_at": _ts(valid_at), "known_at": _ts(known_at), "topic": topic,
            "kinds": list(kinds) if kinds is not None else None,
            "max_items": max_items, "max_chars": max_chars, **extra,
        })
        return self._c._request("POST", f"{self._c._ns(namespace)}/recall", json=body)

    def forget(self, record_id: str, *, namespace: Optional[str] = None) -> Any:
        """Exclude a curated record and its dependents from recall (history is kept)."""
        return self._c._request("POST", f"{self._c._ns(namespace)}/records/{_seg(record_id)}/forget")

    def timeline(self, *, start: Time, end: Time, known_at: Time = None, namespace: Optional[str] = None) -> Any:
        """Ledger report for the event interval [start, end)."""
        params = {"start": _ts(start), "end": _ts(end), "known_at": _ts(known_at)}
        return self._c._request("GET", f"{self._c._ns(namespace)}/timeline", params=params)


class Sources(_Resource):
    """Exact originals and their revisions."""

    def get(self, source_id: str, *, revision: Optional[int] = None, namespace: Optional[str] = None) -> Any:
        return self._c._request("GET", f"{self._c._ns(namespace)}/sources/{_seg(source_id)}", params={"revision": revision})

    def delete(self, source_id: str, *, namespace: Optional[str] = None) -> Any:
        """Remove all live revisions; a tombstone blocks reuse of this ID."""
        return self._c._request("DELETE", f"{self._c._ns(namespace)}/sources/{_seg(source_id)}")

    def history(self, *, after_id: Optional[str] = None, after_revision: Optional[int] = None,
                namespace: Optional[str] = None) -> Any:
        """One page ordered by source ID/revision. Empty page = end."""
        params = {"after_id": after_id, "after_revision": after_revision}
        return self._c._request("GET", f"{self._c._ns(namespace)}/history", params=params)


class Jobs(_Resource):
    def list(self, *, after: Optional[str] = None, namespace: Optional[str] = None) -> Any:
        return self._c._request("GET", f"{self._c._ns(namespace)}/jobs", params={"after": after})


class Methods(_Resource):
    """Candidate procedures; eligible only after matching outcome evidence."""

    def create(self, *, identifier: str, source: JSON, task: str, plan: str, conditions: List[str],
               previous: Optional[str] = None, namespace: Optional[str] = None) -> Any:
        body = _drop_none({"identifier": identifier, "source": source, "task": task, "plan": plan,
                           "conditions": conditions, "previous": previous})
        return self._c._request("POST", f"{self._c._ns(namespace)}/methods", json=body, idempotent=False)

    def select(self, conditions: List[str], *, namespace: Optional[str] = None) -> Any:
        """Returns MethodChoice. Empty or incomplete is NOT permission to run anything."""
        return self._c._request("POST", f"{self._c._ns(namespace)}/methods/select", json={"conditions": conditions})


class Outcomes(_Resource):
    def create(self, *, identifier: str, source: JSON, method_id: str, task: str, actions: List[str],
               conditions: List[str], result: str, quote: str, namespace: Optional[str] = None,
               **extra: Any) -> Any:
        """Record passed/failed feedback after the host has actually checked the result."""
        body = {"identifier": identifier, "source": source, "method_id": method_id, "task": task,
                "actions": actions, "conditions": conditions, "result": result, "quote": quote, **extra}
        return self._c._request("POST", f"{self._c._ns(namespace)}/outcomes", json=body, idempotent=False)


class Resolutions(_Resource):
    def create(self, body: JSON, *, namespace: Optional[str] = None) -> Any:
        """Explicit choice between competing facts (see API reference for fields)."""
        return self._c._request("POST", f"{self._c._ns(namespace)}/resolutions", json=body, idempotent=False)


class Namespaces(_Resource):
    def list(self) -> Any:
        """Namespaces this key can see."""
        return self._c._request("GET", "/v1/namespaces")


class Claims(_Resource):
    def search(self, text: str, *, documents: Optional[List[str]] = None, limit: Optional[int] = None,
               max_chars: Optional[int] = None, min_score: Optional[float] = None,
               namespace: Optional[str] = None) -> Any:
        """Cited claims from uploaded documents. Each hit has citation.document_version
        (sha256 of the exact original) and character spans. `outcome` explains an empty
        answer: known_empty, unknown_entity, boundary (not extracted yet / stale) or
        below_threshold (only matches under `min_score`, a floor on the fused RRF
        score; their count is in dropped_by_threshold)."""
        body = _drop_none({"text": text, "documents": documents, "limit": limit,
                           "max_chars": max_chars, "min_score": min_score})
        return self._c._request("POST", f"{self._c._ns(namespace)}/content/claims/search", json=body)


def evidence_ref(entry: JSON) -> JSON:
    """Build an EvidenceRef from a SourceEntry (never invent the hash)."""
    return {
        "source": "remnexa-upload",
        "ref": entry["identifier"],
        "revision": str(entry["payload"]["revision"]),
        "sha256": entry["sha256"],
    }


__all__ = ["AsyncRemnexa", "Remnexa", "evidence_ref", "APIStatusError"]
