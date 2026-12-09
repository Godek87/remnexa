# Source-object quarantine and online erasure — S08-B

This feature controls **Activity originals** for an exact producer and object
kind/ID inside an existing Memory namespace. It closes the gap where a deleted
source object can return under a new event ID. All revisions and policy versions
of that producer/object use the same restriction.

It does not control the separate asset/message/transcript stores, legacy source
documents, semantic projections or disconnected backups. The current GitHub
connector captures Activity metadata, not those separate originals. Already
returned browser pages cannot be recalled: refresh before viewing current state.

## States and authority

| State | Current reads and ingestion | Next allowed action |
|---|---|---|
| No restriction | Allowed under ordinary permissions | quarantine or erase |
| `quarantined` | Blocked; originals retained, activity indexes removed | release or erase |
| `released` | Ordinary permission checks restored; other object guards still apply | quarantine or erase |
| `erasing` | Permanent denial; online purge can continue | purge |
| `erased` | Permanent denial, no matching online originals remain | none |

Only existing namespace-wide `activity_erase` authority can change state/purge.
`activity_audit` is required for status; `activity_audit` plus `activity_process`
for index rebuild. Producer/read keys cannot gain these powers by sending a
webhook or an object ID. The service rechecks current credentials and permissions
before and after operations. A signed `deleted` notification is an upstream claim,
not authorization to destroy records; a 404 is not interpreted as deletion.

State changes require `expected_version` (0 means absent) and a stable unique
`operation_id`. Exact retries return the original historical receipt with
`duplicate: true`; changed requests under that ID fail. A receipt can therefore
describe an older state after a later action. Use `status` for the current state.
Concurrent transitions cannot both succeed with the same expected version.

## Upgrade an existing Activity installation

1. Stop/drain old API processes, workers and connector jobs. Keep a database backup
   under your existing operational procedure. Do not run old and new workers together.
2. Install the updated package and run the explicit migration with an operator key:

```sh
python -m brain_memory.interfaces.object_control_cli init \
  --directory /absolute/private/customer --namespace work \
  --key-file /absolute/private/operator.token
```

3. Start the updated API/workers and check existing readiness.

Activity v1 DDL/checksum is unchanged. Migration 2 adds object-state and operation
receipt tables with FORCE RLS, plus a marker in the existing migration ledger.
New readiness requires v1 and v2. Old exact-v1 readiness rejects the new marker.
Already constructed old services cannot be stopped by that check; the stop/drain
step is mandatory. New runtime initialization also installs migration 2 explicitly
for enabled Activity namespaces. Legacy installations without Activity stay unchanged.

Do not downgrade by deleting v2 rows/tombstones: an old package would bypass source
restrictions. Recovery means repairing/forward-upgrading with both ledgers intact,
or restoring an isolated backup and reconciling current erasures before exposure.
Archive-v2 automated restore/erasure reconciliation is a separate unfinished stage.

## Inspect and quarantine

Create a private `target.json`; use the **actual configured producer ID**, not the
provider name. GitHub issue identity is the numeric issue ID, not its display number:

```json
{
  "producer": "github-issues",
  "object": {"kind": "github-issue", "identifier": "ACTUAL_NUMERIC_ID"}
}
```

```sh
python -m brain_memory.interfaces.object_control_cli status \
  --directory /absolute/private/customer --namespace work \
  --key-file /absolute/private/operator.token --input-file /absolute/private/target.json
```

No restriction returns JSON `null`. A private `command.json` for a new restriction:

```json
{
  "target": {
    "producer": "github-issues",
    "object": {"kind": "github-issue", "identifier": "ACTUAL_NUMERIC_ID"}
  },
  "operation_id": "review-issue-001",
  "expected_version": 0,
  "action": "quarantine",
  "reason": "operator_review"
}
```

```sh
python -m brain_memory.interfaces.object_control_cli apply \
  --directory /absolute/private/customer --namespace work \
  --key-file /absolute/private/operator.token --input-file /absolute/private/command.json
```

Reasons are `operator_review`, `upstream_deleted`, `access_revoked`. Optional
`hint_hash` cites a received signed hint, but is operator-supplied metadata, not
proof of reconciliation or deletion authority. The signed inbox remains separate;
it is not silently marked reconciled when a control command succeeds.

The receipt contains the new version, `removed`, `remaining`, and `duplicate`.
`remaining` means matching originals still exist, including deliberately retained
quarantined data. It is not a measure of upstream completeness or backup status.

## Release and rebuild

Submit `release` using the current version and a new operation ID. Only quarantine
can be released. Current original reads resume unless another object referenced by
the same event is still restricted. Every object on a multi-object event must pass.

Old Fabric deliveries may already have been acknowledged while quarantined. Release
does not pretend to redeliver them. Explicitly rebuild missing indexes in bounded
batches through the same current-guard/hash-validated worker projection path:

```sh
python -m brain_memory.interfaces.object_control_cli rebuild \
  --directory /absolute/private/customer --namespace work \
  --key-file /absolute/private/operator.token --input-file /absolute/private/target.json
```

Each call returns `rebuilt` (0–100). Repeat until 0. It requires audit/process grants,
is idempotent, does not publish artificial events and performs no business actions.
Other restricted objects remain excluded. No background reindex scheduler is installed.

## Confirm erasure and resume purge

Change the command to `erase`, provide current version/new operation ID and pass
`--confirm-erase`. This sets a **permanent** tombstone before deleting originals:

```sh
python -m brain_memory.interfaces.object_control_cli apply \
  --directory /absolute/private/customer --namespace work \
  --key-file /absolute/private/operator.token --input-file /absolute/private/command.json \
  --confirm-erase
```

Then submit `purge` commands, each with a new operation ID and returned current
version. Every call deletes at most 100 matching originals, their activity indexes
and local intents, and marks their per-event receipts erased. Continue until the
returned state is `erased` and `remaining` is false. Lost response: retry the exact
same command first; do not guess the next version. Restart does not release the fence.

Original read, retained-cursor pagination, Activity evidence, pending outbox,
projection and intake enforce the restriction. Repeated IDs, new IDs and delayed
queues are rejected. The existing connector leaves a rejected page blocked rather
than silently skipping work; automatic provider reconciliation remains unfinished.

## Consistency and limits

- All admission, transitions, purge and projection use the same namespace clock
  lock. New-ID admission cannot race past a committed restriction.
- Query filtering happens before pagination. It applies at current query time,
  independent of the historical `known_at`; no historical access bypass.
- Reads and response transmission are not one atomic transaction. Already fetched
  pointers may publish after quarantine, but contain only identifiers/hashes;
  current projection checks prevent recreation. Published Fabric pointer history
  is retained. Remote browser copies and offline backups are not erased here.
- Current credential checks are not atomic with database commit. Revocation after
  commit may deny the response while retaining a receipt; exact retries recover.
- Privileged coverage counts remain intake/receipt history, not available-original
  counts. Quarantined originals are retained; purge does not delete audit receipts.
- Commands are bounded (8 KiB), keys 4 KiB. Purge/rebuild batches are 100. PostgreSQL
  statement/lock timeouts still apply; quarantine index cleanup is transactional
  and can fail under large load without claiming success. Throughput and multi-year
  scale are not qualified by small synthetic integration fixtures.
- Restrictions are per producer. Creating a different producer ID is an explicit
  administrative migration and must carry relevant tombstones; no automatic
  cross-provider identity equivalence is inferred.

See [implementation status](../IMPLEMENTATION_STATUS.md) for unfinished semantic,
archive, provider reconciliation and customer-release work.
