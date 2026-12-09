# Signed source notification inbox — S08-A

Brain Memory can accept a preserved GitHub `issues` delivery through an explicit
operator CLI. It authenticates the existing Memory credential and backend producer,
verifies HMAC-SHA256 over the **original bytes**, and retains a small reconciliation
hint in PostgreSQL. It does not create an activity, attribute a person, run a model,
erase an original or mark reconciliation complete.

This is a working local adapter, **not a deployed HTTP webhook receiver**. A future
trusted gateway must preserve raw bytes and headers. Do not publish the private
Memory API key in GitHub webhook URLs or browsers. No gateway/daemon is installed.

## Configuration and commands

First configure the existing GitHub producer as described in [CONNECTORS.md](CONNECTORS.md).
Use the same private installation, source JSON, namespace and Memory producer key.
Store a high-entropy shared webhook secret (32–4096 UTF-8 bytes) in the installation's
SecretStore. It is separate from the GitHub API token and Memory key. Never commit it.

Private `webhook.json` contains only its reference:

```json
{"secret_ref": "github-webhook-secret"}
```

Run from `brain-memory`, replacing all example paths with your private paths:

```sh
.venv/bin/python -m brain_memory.interfaces.notification_cli init \
  --directory /private/installation --namespace project \
  --key-file /private/github-memory.token --source-file /private/github-source.json \
  --webhook-file /private/webhook.json
```

This explicitly initializes four additive notification tables with FORCE RLS.
It does not alter activity/checkpoint v1 checksums. Repeat with `status` to read
counts. Producer binding must exactly match the configured source identifier,
normalization and backend origin. Namespace scope comes from server configuration.

Preserve the request body as a file **without parsing/reserializing it**. Translate
the actual delivery headers to a private JSON file with keys `event`, `delivery`,
`signature` (values from `X-GitHub-Event`, `X-GitHub-Delivery`, `X-Hub-Signature-256`).
Then use:

```sh
.venv/bin/python -m brain_memory.interfaces.notification_cli receive \
  --directory /private/installation --namespace project \
  --key-file /private/github-memory.token --source-file /private/github-source.json \
  --webhook-file /private/webhook.json \
  --body-file /private/delivery.raw --headers-file /private/delivery-headers.json
```

The output contains a body digest, numeric repository/issue identities, supported
action, receipt time and `duplicate`. Ordinary actions get `pending_reconciliation`;
`deleted` gets `deletion_review_required`. Receipt time is **not** an occurrence
timestamp. Source files remain the operator's responsibility; the inbox stores
neither body text, titles, comments, actors, URLs nor secrets.

## Replay, limits and recovery

- Maximum raw body: 1 MiB; config 64 KiB; webhook/header/key files 4 KiB. Only
  supported `issues` actions and the configured numeric repository are accepted.
- Atomic PostgreSQL receipts survive process restart. Identical bytes are deduplicated
  even if the unsigned delivery ID changes. Reusing any retained delivery ID for
  different bytes fails. A namespace holds at most 10,000 delivery IDs and 100
  source bindings; capacity fails closed, without deleting replay history.
- GitHub signs the body, not the routing headers or a timestamp. No authenticity
  claim is made about those headers and no timestamp freshness is invented.
  Secret rotation applies immediately; old signatures fail even on a duplicate.
- Changing a source configuration or secret **reference** requires a new connector
  identity. Changing the secret value under the existing reference is rotation.
- Permissions are checked before verification, before persistence and before return.
  Revocation after database commit may leave a retained receipt while denying the
  response; retries deduplicate. Authorization and commit are not one transaction.
- Later ordinary `connector_cli poll` still verifies current provider repository
  access, token, lease and backoff. Intake never bypasses them or advances a cursor.
  Polling does not acknowledge these hints; status remains pending.

A signed deletion is a provider claim, not permission to destroy Memory data.
The separate [object-control CLI](OBJECT_CONTROL.md) now lets an authorized operator
quarantine an exact Activity source object or establish a permanent tombstone and
purge its originals. It requires explicit migration 2 and current erase authority.
The optional hint hash is only a citation; applying a control does not acknowledge
the inbox or prove current upstream access. Automatic provider reconciliation and
policy-controlled propagation are **not implemented here**. A provider 404 is not
treated as deletion; complete upstream synchronization is not claimed.

## Verification and sources

`pytest tests/integration/test_notifications.py`: **15 passed**, real PostgreSQL,
actual separate CLI processes, concurrent delivery, restart, RLS, namespace fences,
revocation, secret rotation, signature failures and capacity. Provider delivery bodies
are synthetic fixtures; no real GitHub webhook was configured or sent in this slice.
Complete Memory regression: **98 passed**, one existing TestClient deprecation.

The implementation follows GitHub's [signature validation](https://docs.github.com/en/webhooks/using-webhooks/validating-webhook-deliveries)
and [delivery headers/payload documentation](https://docs.github.com/en/webhooks/webhook-events-and-payloads#issues),
checked 2026-10-25. Its signature test includes GitHub's published reference vector.
