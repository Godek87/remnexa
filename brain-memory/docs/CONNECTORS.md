# Source connectors

Stage 5 is in progress. The first delivered adapter polls GitHub issue-event
metadata through existing Memory activity receipts and identity/permission checks.
It does not capture issue bodies, comments or attachments. External completeness
is unknown. [Browser extension](BROWSER_EXTENSION.md), [desktop](DESKTOP.md) and
[signed notification inbox](NOTIFICATIONS.md) coverage are tracked separately.
Explicit operator [object quarantine and erasure](OBJECT_CONTROL.md) now fences
Activity intake, reads and processing, including replay with new event IDs.
It requires Activity migration 2; follow its stop/drain and upgrade instructions.

## GitHub operator setup

Use a private Memory installation from CLIENT_QUICKSTART.md. Add a separate key
grant with `activity_ingest` and a backend producer binding: identifier
`github-issues`, version `github-issue-events-v1`, event type
`business.record_updated`, fields `label`, `detail`, `field`, `after`.
Issue its Memory credential with `remnexa issue-key`. Keep that file server-side.
Store a GitHub token with repository Issues read permission in the installation's
SecretStore. The provider token is separate from the Memory credential.

Create a private source JSON file (replace the repository and numeric ID):

```json
{
  "identifier": "github-issues",
  "repository": "YOUR_ORGANIZATION/YOUR_REPOSITORY",
  "repository_id": 123456789,
  "credential_ref": "github-provider-token",
  "api_version": "2026-03-10"
}
```

Run from `brain-memory`:

```sh
uv run --frozen python -m brain_memory.interfaces.connector_cli init \
  --directory /private/installation --namespace project \
  --key-file /private/github-memory.token --source-file /private/github-source.json
```

Replace `init` with `poll` for one page, or `status` for stored progress.
`init` explicitly applies additive connector tables. `status` is not a fresh
provider health check. `poll` performs a current repository access/identity check
before ingesting at most 20 events. There is no automatic daemon or scheduler.
Use the existing activity worker to publish/project accepted originals.

Readers need activity permissions and object visibility for `github-repository`
and `github-issue`. Actors remain unresolved until an operator explicitly links
`github:<numeric-account-id>` in the existing identity directory. A GitHub bot is
not automatically a person. Metadata is a provider report, not proof of human work.

## Recovery and limits

- Stable source IDs survive repeated pages and runtime restart. A 120-second
  fenced lease prevents stale checkpoint writes. Only durable accepted/duplicate
  receipts advance the cursor. Current Memory authority is rechecked.
- Fixed HTTPS origin; no redirects, attachment requests or arbitrary URL fetch.
  Per response: 1 MiB, 20 events; scan ceiling: 1,000 pages; at most 100 retained
  connector configurations per namespace. Rate-limit backoff is persisted.
- Completed scans restart at page 1 after at least 60 seconds. Pagination is not
  a snapshot; new provider insertions may shift pages. Coverage stays unknown.
- Configuration changes require an explicit new connector identity. Erased or
  conflicting events block the page for operator repair; they are not resurrected.
- Counters describe receipts in committed pages, not total work or unique people.
  Crash before checkpoint commit can undercount accepted receipts.
- Provider deletions/ACL changes are not automatically propagated to retained
  originals. An authorized operator can quarantine or permanently erase an exact
  producer/object using the object-control CLI. The signed inbox does not authorize
  those actions, and polling does not reconcile or acknowledge its hints.
  Current Memory access still applies; do not claim full upstream synchronization.

## Verification

`pytest tests/unit/test_github_source.py tests/integration/test_connector_memory.py`
uses provider fixtures plus real PostgreSQL. A separate read-only live run on
2026-10-23 accepted two GitHub events, recreated the runtime, restored the checkpoint
and recovered identical original evidence. No external messages/resources were
created. This tiny run is not a provider scale qualification.

See the stage-5 OpenSpec report for commands, versions and remaining scenarios.
