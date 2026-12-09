# Activity integration — foundation and host capture

This is the real activity foundation for connecting a customer's web application,
backend and CLI to Brain Memory (Remnexa). It is **not a universal browser recorder, SaaS connector, speech system or complete
memory product**. The [Web/CLI integration](WEB_CAPTURE.md) now adds an explicit
allowlisted SDK, a transactional host outbox and a working task application.
The full status is tracked in [IMPLEMENTATION_STATUS](../IMPLEMENTATION_STATUS.md).

## What is recorded

Your trusted backend submits bounded structured events through
`POST /v1/namespaces/{namespace}/activity/batch`. A valid API key authenticates
that service. It does not identify a human and does not automatically monitor
any application. Capture must be explicitly integrated and allowed by policy.

Supported initial event types:

| Producer authority | Allowed taxonomy |
|---|---|
| browser observation | ui.page_viewed, ui.element_activated, ui.form_submitted, ui.field_changed |
| backend report | business.record_updated, business.operation_failed, task.completed, task.reopened, quality.check_recorded, plus explicitly configured types |
| CLI report | cli.command_finished |

These are reports from configured sources. A backend report is not independent
proof that an external database transaction really committed. The reference
transactional producer in stage 2 ties emission to a host commit. A browser
click is never upgraded to a completed business operation. A CLI exit code is
not evidence that a business outcome was successful.

`context.actor` remains the API principal, e.g. `remnexa.backend`. Human identity
is a separate `person_id`, obtained only from a versioned operator directory
mapping for a trusted backend/CLI account. Browser account assertions remain
unverified by default. An explicit `trusted_host_session: true` producer can
resolve an account supplied by a trusted host backend; its credential must stay
on that backend. The event remains a browser observation. Shared/unmapped accounts stay `person_id: null`. Correcting a mapping
does not rewrite past event originals. This directory is an operator assertion,
not a biometric identity verification system.

## Configure rights and capture

Existing `read`, `write`, `forget` keys gain **no activity privileges**.
Each applicable key also needs an `activity` binding for the namespace.

```json
{
  "credential_ref": "backend-hash",
  "grants": {"customer-project": ["activity_ingest"]},
  "activity": {
    "customer-project": {
      "producer": {
        "identifier": "project-backend",
        "origin": "backend",
        "version": "capture-policy-1",
        "event_types": ["business.record_updated", "task.completed"],
        "fields": ["label", "field", "before", "after"],
        "first_sequence": 1
      }
    }
  }
}
```

Add this key object to the existing server `keys` configuration. The namespace
must already exist in `namespaces`. Keep the credential file on the server.
Do not put a long-lived API key in browser JavaScript. A host backend must map
its authenticated session to an allowed capture policy and account.

Independent actions:

| Right | Authority |
|---|---|
| activity_ingest | Submit events through its configured producer policy |
| activity_read | Read permitted people and all referenced objects |
| activity_identity | Manage namespace-wide operator identity mappings |
| activity_process | Publish/process namespace-wide pointers |
| activity_audit | Read namespace-wide sequence and processing counts |
| activity_erase | Explicitly erase any activity original in the namespace |

The last four are privileged, namespace-wide rights. Do not grant them to end
users merely because those users can read their own activity. Workers need only
`activity_process` plus an empty activity binding. Readers need an explicit
visibility policy, for example:

```json
{
  "visibility": {
    "person_ids": ["employee-42"],
    "objects": [{"kind": "task", "identifier": "task-17"}]
  }
}
```

A record is visible only if its person **and every referenced object** are
allowed. `all_persons: true` and `all_objects: true` explicitly authorize a broad
reader; the defaults deny everything. Unknown people are not included in a
person-specific view. Filters do not grant rights.

Grants/capture policies are loaded on process startup. Restart after config
changes; existing cursor continuation is rejected when its visibility changes.
Credential digest is rechecked per operation, before output and worker mutation.
Revocation/rotation blocks subsequent calls. No authorization check can undo a
transaction that already committed before a concurrent revocation.

## Initialize and run

Apply the additive, versioned tables explicitly after editing configuration:

```sh
uv run --frozen remnexa init-db --directory /absolute/private/remnexa
uv run --frozen remnexa serve --directory /absolute/private/remnexa --port 8811
uv run --frozen remnexa activity-worker --directory /absolute/private/remnexa \
  --namespace customer-project --key-file /absolute/private/worker.token
```

`init-transport` from the existing operator instructions must have installed
Fabric's event transport first. `activity-worker --once` reconciles at most 100
pending publications and handles at most one delivery; a normal worker repeats.
It does not call an LLM or execute external business commands. The old `worker`
continues to process text extraction; it is a different explicit command.

The runtime verifies activity migration checksum and FORCE RLS. It uses the
existing scoped PostgreSQL adapter and Brain Fabric EventTransport, not a new
broker. Installations without activity bindings keep their legacy schema surface.

## Submit, retry and recover

```json
{
  "events": [{
    "event_id": "task-save-17",
    "event_type": "business.record_updated",
    "occurred_at": "2026-10-22T10:00:00Z",
    "account_id": "host-account-42",
    "stream_id": "backend-node-1",
    "sequence": 1,
    "session_id": "session-7",
    "operation_id": "save-task-17",
    "correlation_id": "customer-request-9",
    "objects": [{"kind": "task", "identifier": "task-17", "revision": "2"}],
    "data": {"field": "status", "before": "open", "after": "completed"}
  }]
}
```

The host assigns a stable event ID and stream sequence. Keep them unchanged
across retries, timeouts and restarts. Keep sequence origins stable; use a new
stream ID for a genuinely new sequence. Do not send arbitrary environment
variables, command arguments, authorization headers or secret input fields.

A batch has 1–100 events, and the existing 128 KiB HTTP body limit still applies.
Each event's normalized input is limited to 24,000 UTF-8 bytes. Typed field bounds
are in OpenAPI. Producer/stream IDs used in paths exclude `/`. No file or large
message upload is implemented by this endpoint.

Structural validation rejects a malformed batch **before any write**. Valid
items have separate transactions. Response HTTP 200 contains per-event results:

- `accepted`: original, receipt and publication intent committed together.
- `duplicate`: the same producer/event ID and exact normalized input already exist.
- `rejected`: policy, erasure tombstone, event-ID conflict or stream-position conflict.
- `retryable`: persistence was unavailable; replay the identical event.

An accepted receipt does not claim projection completion. Do not retry rejected
items automatically. If the request fails after some items commit, retry the
same batch: persisted receipts recover accepted items without duplicates.

The server rejects non-allowlisted fields/types and recognizable secret patterns
before storage. This is bounded policy enforcement, **not a universal DLP system**.
Clients must exclude sensitive data at source. Text that asks the service to
change permissions or execute commands stays ordinary evidence data.

## Human identity and original evidence

An operator may PUT `/activity/identities`:

```json
{
  "producer": "project-backend",
  "account_id": "host-account-42",
  "version": 1,
  "person_id": "employee-42",
  "valid_from": "2026-01-01T00:00:00Z",
  "basis": "operator_directory"
}
```

Versions must increase. The latest applicable version at the event time is used;
an expired latest link does not fall back to an older person. New assignments
have their own effective period. Use `person_id: null` for shared/unknown accounts.
The accepted event stores the exact attribution version it used.

GET `/activity/originals/{identifier}` returns `{entry, evidence}`: the persisted
original and a ready-to-use evidence reference. Its
`remnexa-activity` evidence hash covers the complete canonical JSON original.
POST `/activity/evidence/verify` accepts the standard `EvidenceRef` schema. This
adapter implements the existing EvidenceVerifier port. Activity references are
not yet accepted as text-journal method/outcome evidence or searched as semantic
facts; that bridge belongs to the later sourced-episode stage.

## Timeline and coverage

POST `/activity/timeline` with `start`, `end`, `known_at`, optional `person_id`,
`object`, `limit` (1–100). Period is `[start,end)` and observed time is at most
`known_at`. The first page pins a committed ingestion watermark. Continue with
the **same query** plus `next_cursor`. Cursors are opaque, expire after 15 minutes,
and bind caller, namespace, filters and visibility. Late arrivals after the
watermark do not appear halfway through that traversal; start a new one to see
them. Erasure and current access restrictions still apply immediately.

GET `/activity/coverage/{producer}/{stream}` calculates received positions,
erased receipts, unpublished intents, projections and missing sequence ranges
from all persisted receipts in that stream. The gap list is bounded to 100 and
reports `gaps_truncated`. No events means unknown initial sequence. Contiguous
sequence numbers prove only receipt continuity, never that all human activity
was captured. `external_coverage` remains `unknown`.

## Erasure, archive and operational limits

DELETE `/activity/originals/{identifier}` removes the live original, intent and
projection. A non-content receipt tombstone prevents the old event ID or queue
pointer from reconstructing erased content. Transport keeps its immutable pointer
audit, including service context and a hash. This is not deletion of offline
backups, previously exported files or data held by the host application.

Legacy v1 export/import are refused for activity-enabled namespaces because they
would omit activity. Use an operator-managed PostgreSQL backup and current erasure
reconciliation until streaming v2/restore gates are implemented and tested in
stage 7. No archive-completeness claim is made by this stage.

This implementation has no retention scheduler, billion-event throughput claim,
managed HA, cloud billing or registry-published client SDK yet. Each namespace uses a
short transaction clock lock for commit ordering; qualify throughput with the
customer workload. Semantic understanding, speech, large assets, full-range
reports and compensation remain separate stages in the owner plan.
