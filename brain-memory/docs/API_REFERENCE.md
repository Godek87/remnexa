# REST API reference

Contract: `/v1`; package `0.2.0a1`. The service's OpenAPI info version is `0.2.0`.
The [generated schema](openapi.json) defines exact JSON fields and validation.
Retrieve `/openapi.json` from the running server to inspect its deployed version.
Swagger UI and ReDoc are disabled; `/docs` is not an application endpoint.

## Operation inventory

All private operations use `Authorization: Bearer <complete API key>`.
`R`, `W`, `F` below mean namespace `read`, `write`, `forget`.
Curated writes need W and readable source evidence; retries also require R.
Grant R+W to their trusted application caller. Activity access uses separate grants and an explicit server binding; see
[Activity integration](ACTIVITY_INTEGRATION.md). Identity-directory writes require
`activity_identity`; API-key management remains operator-only.

| Method | Path | Required access | Successful result |
|---|---|---|---|
| `GET` | `/health/live` | Public | Process alive; does not test dependencies |
| `GET` | `/health/ready` | Valid key | Database role/tables/RLS; separate optional speech availability, not whole pipeline readiness |
| `GET` | `/v1/namespaces` | Valid key | Granted aliases and pilot limits |
| `PUT` | `/v1/namespaces/{namespace}/sources/{source_id}` | W | Persisted SourceEntry; no immediate extraction request |
| `GET` | `/v1/namespaces/{namespace}/sources/{source_id}` | R | Exact revision if supplied, otherwise latest |
| `PUT` | `/v1/namespaces/{namespace}/events/{source_id}` | W + readable evidence | Source plus curated episodic MemoryRecord |
| `POST` | `/v1/namespaces/{namespace}/records` | W + readable evidence | Curated MemoryRecord |
| `POST` | `/v1/namespaces/{namespace}/recall` | R | Structured curated MemoryContext |
| `POST` | `/v1/namespaces/{namespace}/remember` | R | Evidence readout from curated records |
| `POST` | `/v1/namespaces/{namespace}/records/{record_id}/forget` | F | Excluded from curated recall; physical erasure not performed |
| `GET` | `/v1/namespaces/{namespace}/export` | R + can_export | NamespaceExport, including private source contents |
| `GET` | `/v1/namespaces/{namespace}/timeline` | R | Accepted-ledger counts and UTF-8 bytes for a period |
| `PUT` | `/v1/namespaces/{namespace}/journal/{source_id}` | R+W | Durable source plus Job; processing may remain pending |
| `POST` | `/v1/namespaces/{namespace}/process` | R+W | One processed Job or null; operator/demo use |
| `GET` | `/v1/namespaces/{namespace}/jobs` | R | Page of up to 100 jobs |
| `GET` | `/v1/namespaces/{namespace}/history` | R | Page of up to 100 source revisions |
| `DELETE` | `/v1/namespaces/{namespace}/sources/{source_id}` | F | Live source/dependent data erased; backup policy remains external |
| `POST` | `/v1/namespaces/{namespace}/search` | R | Quoted journal facts, provenance and completeness flags |
| `POST` | `/v1/namespaces/{namespace}/methods` | R+W | Method candidate; not yet a successful procedure |
| `POST` | `/v1/namespaces/{namespace}/outcomes` | R+W | Explicit operator feedback with exact source quote |
| `POST` | `/v1/namespaces/{namespace}/methods/select` | R | Eligible methods, blocked IDs, outcome evidence |
| `POST` | `/v1/namespaces/{namespace}/resolutions` | R+W | Sourced choice between competing facts |

| `POST` | `/v1/namespaces/{namespace}/activity/batch` | activity_ingest + producer policy | Per-event durable receipts |
| `PUT` | `/v1/namespaces/{namespace}/activity/identities` | activity_identity | Versioned operator directory link |
| `POST` | `/v1/namespaces/{namespace}/activity/timeline` | activity_read + person/object scope | Stable page with watermark and cursor |
| `GET` | `/v1/namespaces/{namespace}/activity/coverage/{producer}/{stream}` | activity_audit | Accepted sequence gaps and processing counts |
| `GET` | `/v1/namespaces/{namespace}/activity/originals/{identifier}` | activity_read + person/object scope | Immutable activity original |
| `POST` | `/v1/namespaces/{namespace}/activity/evidence/verify` | activity_read + person/object scope | Current original hash verification |
| `DELETE` | `/v1/namespaces/{namespace}/activity/originals/{identifier}` | activity_erase | Online erasure and replay tombstone |

| `PUT` | `/v1/namespaces/{namespace}/content/assets/{identifier}` | content_ingest + content binding/object scope | See [original content contract](CONTENT_ORIGINALS.md) |
| `GET` | `/v1/namespaces/{namespace}/content/assets/{identifier}` | content_read + content binding/object scope | See [original content contract](CONTENT_ORIGINALS.md) |
| `PUT` | `/v1/namespaces/{namespace}/content/assets/{identifier}/chunks/{index}` | content_ingest + content binding/object scope | See [original content contract](CONTENT_ORIGINALS.md) |
| `GET` | `/v1/namespaces/{namespace}/content/assets/{identifier}/chunks/{index}` | content_read + content binding/object scope | See [original content contract](CONTENT_ORIGINALS.md) |
| `POST` | `/v1/namespaces/{namespace}/content/assets/{identifier}/finalize` | content_ingest + content binding/object scope | See [original content contract](CONTENT_ORIGINALS.md) |
| `GET` | `/v1/namespaces/{namespace}/content/assets/{identifier}/parts` | content_read + content binding/object scope | See [original content contract](CONTENT_ORIGINALS.md) |
| `POST` | `/v1/namespaces/{namespace}/content/claims/search` | content_read + content binding/object scope | Cited claims: exact version + spans; `outcome` explains empty answers. Optional `min_score` (0–1) is a floor on the fused RRF score; cut results are counted in `dropped_by_threshold`, and `below_threshold` means only cut results existed |
| `GET` | `/v1/namespaces/{namespace}/consolidation/decisions` | read | Append-only consolidation decision log (`after`, `limit` ≤ 500): record, revision, decision, reason, rules/model version, time. Read-only; passes run only from the operator worker |
| `PUT` | `/v1/namespaces/{namespace}/content/messages/{identifier}` | content_ingest + content binding/object scope | See [original content contract](CONTENT_ORIGINALS.md) |
| `GET` | `/v1/namespaces/{namespace}/content/messages/{identifier}/revisions/{revision}` | content_read + content binding/object scope | See [original content contract](CONTENT_ORIGINALS.md) |
| `DELETE` | `/v1/namespaces/{namespace}/content/{kind}/{identifier}` | content_erase + content binding/object scope | See [original content contract](CONTENT_ORIGINALS.md) |
| `POST` | `/v1/namespaces/{namespace}/content/evidence/verify` | content_read + content binding/object scope | See [original content contract](CONTENT_ORIGINALS.md) |
| `POST` | `/v1/namespaces/{namespace}/content/quotes/verify` | content_read + content binding/object scope | See [original content contract](CONTENT_ORIGINALS.md) |
| `POST` | `/v1/namespaces/{namespace}/content/publish` | content_process + content binding/object scope | See [original content contract](CONTENT_ORIGINALS.md) |

| `PUT` | `/v1/namespaces/{namespace}/speech/requests/{identifier}` | content_ingest + original producer | [Voice contract](VOICE.md) |
| `GET` | `/v1/namespaces/{namespace}/speech/requests/{identifier}` | content_read + current source visibility | [Voice contract](VOICE.md) |
| `POST` | `/v1/namespaces/{namespace}/speech/requests/{identifier}/retry` | content_ingest + original producer | [Voice contract](VOICE.md) |
| `POST` | `/v1/namespaces/{namespace}/speech/process-one` | content_process + content_read + namespace object scope | [Voice contract](VOICE.md) |
| `GET` | `/v1/namespaces/{namespace}/speech/transcripts/{identifier}/revisions/{revision}` | content_read + current source visibility | [Voice contract](VOICE.md) |
| `POST` | `/v1/namespaces/{namespace}/speech/transcripts/{identifier}/corrections` | content_ingest + original producer | [Voice contract](VOICE.md) |
| `GET` | `/v1/namespaces/{namespace}/speech/search` | content_read + current source visibility | [Voice contract](VOICE.md) |
| `POST` | `/v1/namespaces/{namespace}/speech/evidence/verify` | content_read + current source visibility | [Voice contract](VOICE.md) |

Successful operations currently return **200**, including PUT, POST and DELETE.
`/openapi.json` is public framework metadata, not listed as a schema operation.
There is no `/mcp`, `/jobs/{id}`, signup, key-management or HTTP import
endpoint. Archive import is an operator CLI operation.

## Sources and idempotency

Sources, events and journal PUTs accept SourceInput:

```json
{
  "revision": 1,
  "text": "Mira owns Project Orion. Its recovery code is cobalt-731.",
  "event_time": "2026-10-01T09:00:00Z"
}
```

`source_id` permits 1–128 ASCII letters, digits, underscores or hyphens. Revisions
are positive integers up to 2,147,483,647. For a new version choose a number above
the current maximum; consecutive numbers are recommended but not required.
The server assigns `observed_at`, actor and SHA-256. `event_time` must be timezone
aware and describes the event, not when the service first learned about it.

Replaying exactly the same ID, revision, text and event time returns the accepted
version. Changing that payload under the same version returns 409. Higher
revisions preserve previous originals. Compare returned revision/hash when
reconciling uncertain network results; do not generate a new ID for every retry.

`/sources` does not immediately queue extraction. Worker startup reconciliation
can later enqueue accepted originals without jobs, including those uploaded via
`/sources`. It is not a permanent extraction opt-out. Use `/journal` when you need
an explicit job receipt. No endpoint fetches an arbitrary URL or parses a PDF.

## Processing and recovery

Original persistence precedes job publication and model work. If publication
fails, the original may already exist. Repeat the identical journal PUT to
repair that gap; startup reconciliation also checks missing publications.
Completed identical work reuses its extraction. Re-submitting a failed job
queues a retry after its underlying problem is fixed.

| Job state | Client meaning |
|---|---|
| pending | Original accepted, extraction outstanding |
| running | Processing attempt started; respect the client deadline |
| completed | Projection commit finished; zero extracted facts is possible |
| failed | Check sanitized error, fix dependency/size/configuration, then retry |
| cancelled | Contract supports this value; no customer cancellation route exists |

The normal operator runs `remnexa worker`. `/process` processes one available job,
not necessarily the job your client just submitted. A null result means no item
was processed by that call; it is not a receipt for a particular source.
Leases allow interrupted work to be reclaimed. Failed work is not silently
retried forever. Restore converts pending/running jobs to failed with
`restore_requires_requeue`; explicitly resubmit before expecting extraction.

`GET /jobs?after=<last identifier>` uses ID ordering. To watch an existing job,
rescan from the first page: advancing the cursor does not show updates to earlier
IDs. `GET /history?after_id=<last identifier>&after_revision=<last revision>`
uses source-ID/revision ordering. Neither cursor is a timestamp or a frozen
snapshot. Stop on an empty page; restart a scan to discover concurrent insertions
behind a cursor. There is no configurable HTTP page size or push subscription.

## Search and time

See [examples/search.json](examples/search.json). Set `known_at` to current UTC
after ingestion for current recall; the checked-in example dates are illustrative.
`valid_at` and `known_at` are both required and timezone aware. Future `known_at`
is rejected. Source event and observation times drive the historical cut;
`projected_at` is separate. This is not a replay of exactly what an earlier model
had extracted at that moment, nor an Enterprise Epoch snapshot.

The service combines indexed lexical candidates, optional local-model query
expansion and bounded links between explicitly named entities. It does not yet
provide a general vector ANN index, universal entity resolution or a truth oracle.
`semantic: false` avoids query expansion and works over already extracted facts.
If no facts were extracted, storing originals alone will not make them appear
in this search. Open originals/history or arrange processing.

Inspect `facts[].claim.quote`, `facts[].source`, `epistemic`, `conflicts`,
`insufficient_evidence`, `degraded`, `truncated`, `candidate_limit` and `usage`.
An exact quote proves source correspondence, not factual truth. `reported_candidate`
must not become an approved business action without the host's policy checks.
Conflicts identify competing normalized subject/predicate pairs. Do not silently
choose a convenient value. Use an authorized explicit resolution where appropriate.

## Methods, outcomes and resolutions

`POST /methods` accepts `identifier`, `source`, `task`, `plan`, `conditions` and
optional `previous`. Source references contain `source: remnexa-upload`, `ref`,
decimal revision as a string and the exact SHA-256. Get the hash from SourceEntry;
never invent one. A method is a candidate until matching outcome evidence exists.

`POST /outcomes` accepts an identifier, exact source, method_id, task, actions,
conditions, passed/failed result and a literal quote. `verification` is
`operator_feedback`; this is not a cryptographic proof of tool execution.
The trusted host must perform the task/check before reporting it. The working
[Decimal example](../examples/local_memory_demo.py) executes a calculation before
recording the result. It uses synthetic business data and a real HTTP/model call.

Select with `{"conditions":["Python","currency","EUR"]}`. Conditions use
normalized literal set matching, not free-form semantic judgment. Matching
failures block reuse; matching successes can make a method eligible. Missing,
stale or deleted evidence prevents reuse. A new method linked through `previous`
does not inherit an old success. Candidate bounds can return `incomplete`; never
treat an incomplete or empty selection as permission to run an arbitrary method.

`POST /resolutions` needs identifier, source, selected fact ID, rejected fact IDs,
reason, effective_at and recorded_at. Selected/rejected facts must compete on the
same normalized subject/predicate. The current schema requires recorded_at, but
the server replaces it with its clock. Original claims remain in history.

## Reports, retention and archives

Timeline requires `start`, `end`, `known_at`: the event interval is `[start,end)`;
observation time is at most known_at. It reports source versions, distinct sources
and UTF-8 bytes, with `calculation_version: ledger-count-v1`. Completeness concerns
the accepted ledger only; external ingestion coverage is unknown. It currently
materializes the archive internally, so it is not a qualified large-scale report.

Curated forget excludes a record/dependents from recall. Source DELETE removes
all live revisions and dependent projections, leaving a non-content tombstone
that blocks reusing the erased source ID. It does not erase offline backups,
external documents, past model outputs or trained model parameters.

Legacy export is refused for an activity-enabled namespace: v1 does not contain
the activity ledger. Until streaming archive v2 is implemented, operators must
back up PostgreSQL and reconcile erasure records separately.

Legacy export includes private text originals, memory and artifacts, but not service keys
or DSNs. Import requires a fresh initialized target with identical namespace
identity; there is no merge-into-populated-target restore. See
[Operations](OPERATIONS.md#recovery) for the backup/erasure reconciliation duty.

## Limits

| Boundary | Current value |
|---|---|
| Request body | 128 KiB; body receive deadline 10 seconds |
| Service concurrency | Default 8; configurable 1–32 |
| Rate budget | Default 120 requests/key/minute; process-local; resets on restart |
| Source text | 20,000 characters/version |
| Semantic extraction | 4,000 UTF-8 bytes/source, at most 24 claims |
| Model deadline | Default 90 seconds, configurable up to 120 |
| Journal history | Row-based, disk-limited; 1,201-source regression is not capacity qualification |
| Search text | 1–2,000 characters |
| Search result budget | max_items 1–50 (default 12), max_chars 100–100,000 (default 12,000) |
| Graph traversal | 0–2 hops; default 1 |
| Candidate scan | Bounded at 500; completeness flags must be handled |
| Curated snapshot | 1,000 records / 8,000,000 bytes per namespace |
| Archive import | At most 256 MiB; export currently materializes in memory |

Character budgets are not LLM token budgets. These are enforced bounds, not an
SLA or a throughput guarantee. Oversized originals can be stored successfully
but fail extraction; automatic document chunking is a separate planned change.

## Errors and retries

| HTTP | Meaning | Client action |
|---|---|---|
| 401 | Missing, malformed, unknown, rotated or revoked key | Fix credential; do not loop |
| 403 | Namespace/action/source/export denied | Ask the operator for the intended grant |
| 404 | Source unavailable | Verify ID/revision and intended namespace |
| 408 | Request body deadline | Retry a bounded complete body if operation is idempotent |
| 409 | Conflicting revision/ID or concurrent change | Read existing state and reconcile |
| 413 | HTTP body too large | Reduce request; no multipart upload is provided |
| 422 | Schema/domain input invalid | Correct payload/time/reference; do not retry unchanged |
| 429 | Rate or memory capacity bound | Back off for rate pressure; capacity needs operator action |
| 503 | Dependency unavailable or concurrency exhausted | Bounded retry after checking health/jobs |

Every error body is one envelope:
`{"error":"<code>","retryable":true|false,"agent_action":"<action>","detail"?:"..."}`.
`agent_action` is one of `retry_with_backoff`, `fix_request`, `reauthenticate`,
`ask_operator`, `read_and_reconcile`, `reduce_request`. Agents should follow it
instead of parsing `detail`, which is human text and may change. Request
diagnostics use `X-Request-ID`; responses disable caching. Do not log source text
or credentials by default. There is no guaranteed Retry-After header.

Recommended client policy: explicit connect/read deadlines, at most three retries
with exponential backoff and jitter, total deadline, exact idempotent payloads.
These retries are a client responsibility, not behavior of a published SDK.
After a timeout, inspect source/job state before declaring data lost or resending
a different operation. Preserve the original request timestamp across retries.
