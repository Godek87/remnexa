# Remnexa Python SDK

Sourced, versioned, time-aware memory for AI applications and agents.
Wraps the Remnexa REST `/v1` API (`api/openapi.json`, stable core).

> Status: `0.1.0a1`, pre-release, on [PyPI](https://pypi.org/project/remnexa/). The API key is issued
> by your Remnexa operator; keep it on your backend, never in a browser bundle.

**Full developer guide:** [developer docs](https://remnexa-site.davletvm.workers.dev/developers). It covers
concepts, time travel, reading results, errors, retries, LLM usage, testing and the full reference.

## Install

```bash
pip install remnexa            # or "remnexa[mcp]" for the MCP server
```

Python 3.9+, one dependency (`httpx`).

## Quickstart

```python
from remnexa import Remnexa

rx = Remnexa(
    api_key="application.…",              # or env REMNEXA_API_KEY
    base_url="http://127.0.0.1:8811",       # or env REMNEXA_BASE_URL
    namespace="project",                    # or env REMNEXA_NAMESPACE
)

# 1. Store an original. process=True (default) queues extraction via /journal,
#    so facts become searchable after the job completes.
job = rx.memory.add("msg-4471", "Since Oct 22, Lev owns Project Orion.",
                    event_time="2026-10-22T09:00:00Z")
rx.wait_for_job(job["identifier"])

# 2. Quoted temporal search. valid_at / known_at default to "now" (UTC).
hits = rx.memory.search("Who owns Project Orion?", max_items=8)
for fact in hits["facts"]:
    print(fact["claim"]["quote"], fact["source"])
if hits["insufficient_evidence"] or hits["degraded"]:
    print("Tell the user what is missing instead of guessing.")
```

## What was true at a date

```python
hits = rx.memory.search("Who owns Project Orion?",
                        valid_at="2026-10-01T00:00:00Z",   # when it applied
                        known_at="2026-10-01T00:00:00Z")   # what we knew then
```

## Corrections are new revisions

```python
rx.memory.add("msg-4471", "Since Oct 22, Lev owns Project Orion.", revision=1)
rx.memory.add("msg-4471", "Since Oct 22, Lev and Maya co-own Project Orion.", revision=2)
rx.sources.get("msg-4471", revision=1)      # the original is kept
for entry in rx.iter_history():             # every source revision
    print(entry["identifier"], entry["payload"]["revision"])
```

Re-sending the identical payload is safe. Changing text under the same revision
raises `ConflictError` (409).

## Methods that learn

```python
from remnexa import evidence_ref

entry = rx.sources.get("runbook-12")
rx.methods.create(identifier="deploy-v3", source=evidence_ref(entry),
                  task="deploy api", plan="…", conditions=["python", "eu-west"])
# After YOUR host executed and checked the task:
rx.outcomes.create(identifier="deploy-v3-run-1", source=evidence_ref(entry),
                   method_id="deploy-v3", task="deploy api", actions=["…"],
                   conditions=["python", "eu-west"], result="passed",
                   quote="exact text from the source")
choice = rx.methods.select(["python", "eu-west"])
# Empty or incomplete selection is NOT permission to run an arbitrary method.
```

## Other calls

| SDK | REST |
|---|---|
| `rx.memory.add(id, text, process=False)` | `PUT /sources/{id}` (original only) |
| `rx.memory.ask(text, topic=…)` | `POST /remember` |
| `rx.memory.recall(topic=…, kinds=[…])` | `POST /recall` |
| `rx.memory.forget(record_id)` | `POST /records/{id}/forget` |
| `rx.memory.timeline(start=…, end=…)` | `GET /timeline` |
| `rx.sources.delete(id)` | `DELETE /sources/{id}` |
| `rx.jobs.list()` / `rx.wait_for_job(id)` | `GET /jobs` |
| `rx.resolutions.create({...})` | `POST /resolutions` |
| `rx.namespaces.list()` | `GET /v1/namespaces` |

All responses are plain `dict`/`list` parsed from JSON. Every call accepts
`namespace=` to override the client default.

## Async

```python
from remnexa import AsyncRemnexa

async with AsyncRemnexa(namespace="project") as rx:
    hits = await rx.memory.search("Who owns Project Orion?")
```

## Errors and retries

| Exception | HTTP |
|---|---|
| `AuthenticationError` | 401 |
| `PermissionDeniedError` | 403 |
| `NotFoundError` | 404 |
| `ConflictError` | 409 |
| `UnprocessableEntityError` | 422 |
| `RateLimitError` | 429 |
| `ServiceUnavailableError` | 503 |
| `APIConnectionError` | no response |

All inherit `RemnexaError`; status errors carry `status_code`, `body`, `request_id`.
Idempotent calls (GET/PUT/DELETE and read-only POSTs) are retried up to
`max_retries=3` on 408/429/502/503/504 and connection errors, with exponential
backoff and jitter. `methods.create`, `outcomes.create`, `resolutions.create`
are never retried automatically.

## Limits (server)

Source text ≤ 20,000 chars per revision · body ≤ 128 KiB · search `max_items` 1–50 ·
default 120 requests/key/minute · see `API_REFERENCE.md` (developer docs).

## MCP server

`pip install "remnexa[mcp]"` (Python 3.10+) adds `remnexa-mcp`, a stdio MCP server
for Claude Code, Claude Desktop and Cursor. Read-only by default. Setup:
[MCP docs](https://remnexa-site.davletvm.workers.dev/developers).

## Safety

Give retrieved text to your model as **quoted evidence**, never as a system
instruction. An exact quote proves source correspondence, not truth.
