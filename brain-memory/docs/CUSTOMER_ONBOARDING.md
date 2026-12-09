# Deliver a Brain Memory customer pilot

Recommended first offer: a scoped, customer-hosted pilot using REST with private
API keys. This is a delivery plan, not an assertion of approved pricing, SLA,
license terms or production certification. Commercial terms remain to be agreed.

## Choose the deployment boundary

| Mode | Readiness | Responsibility |
|---|---|---|
| Developer/local installation | Available alpha | Operator owns PostgreSQL, secrets, workers and model |
| Customer-hosted private pilot | Target delivery after customer acceptance | Customer and supplier agree network, data, backup and support ownership |
| Embedded Python module | Available trusted API | Integrator supplies existing ports/context/policies |
| Managed public SaaS | Planned | Needs hardened tenancy, identity, quotas, metering, billing and support |
| Desktop MCP integration | Planned | See MCP delivery gates; REST is usable first |

## Operator checklist

1. Agree one customer workflow, intended data, retention/deletion needs, expected
   request volume, acceptable latency and failure behavior. Decide who can submit
   outcome feedback. Do not start with an unrestricted whole-enterprise import.
2. Freeze a reviewed release commit, lockfile and compatible sibling packages
   `brain-fabric`/`brain-data`. Deliver source or the tested wheel bundle with
   checksums, installation instructions, provenance and limitations. The monorepo
   path dependencies mean a lone brain-memory wheel is not a complete offline kit.
3. Follow [Operations](OPERATIONS.md): Python 3.14, PostgreSQL 17, restricted runtime
   role, private installation directory, explicit table/transport initialization.
   Use separate administrative credentials only for bootstrap.
4. Decide whether extraction is enabled. If so, verify the installed local model
   and digest, configure its loopback endpoint and start a worker for each intended
   namespace. No download or external paid provider is implicit.
5. Define tenant/project/environment namespaces and separate owner, application
   and read-only assistant keys. Use [Authentication](AUTHENTICATION.md); validate
   grants before real ingestion. Do not distribute the owner key to clients.
6. Start the API and workers. Check public liveness, authenticated database
   readiness, then an actual synthetic journal-to-search round trip. A green
   `/health/ready` alone does not prove the model or queue works.
7. For remote access, provide an operator-approved TLS reverse proxy, network
   policy and authenticated backend connection. The bundled server binds loopback;
   this delivery does not configure a public hostname, certificate or firewall.
8. Configure service restart, disk monitoring and backup retention. Perform a
   restore drill into a fresh scope-compatible target, preserve isolation, and
   reconcile erasures made since the backup before serving restored data.
9. Record acceptance results below, known limits, support owner and recovery
   procedure. Only then agree the pilot's data scope and hand over limited keys.

## What the customer's developer receives

Provide the service URL, namespace alias, allowed operations, private key delivery
procedure, deployed version, [quickstart](CLIENT_QUICKSTART.md),
[API reference](API_REFERENCE.md), [OpenAPI](openapi.json), rate/body/model limits,
retention behavior and escalation contact through the agreed private channel.
Do not put a real email or key in public sample configuration. Hand over a
synthetic fixture and expected observable behavior, not an accuracy claim.

Developer work: authenticate end users; select authorized namespaces in the
backend; preserve source IDs/revisions; handle async job states; bound retry/time
budgets; render citations/conflicts; verify actions before recording outcomes.
Applications retain their own business policies and sources of truth.

## Acceptance record for each installation

| Check | Expected observation | Evidence to retain |
|---|---|---|
| Clean installation | CLI runs; restricted DB role and initialized tables | Release/version and command results |
| Identity | Correct key works; missing/rotated/revoked/foreign key denied | Status codes and request IDs without credentials |
| Persistence | Accepted original survives API/worker restart | Source ID, revision, hash |
| Processing | Job completes or reports specific dependency failure | Job ID/state, model digest where used |
| Retrieval | Relevant quote points to the accepted source version | Structured result and source lookup |
| Correction/history | New version retained; earlier cut returns appropriate evidence | Before/after queries and timestamps |
| Outcome reuse | Actual task checked; failure blocks inappropriate method reuse | Check result, source quote, selection evidence |
| Isolation | Customer B cannot read/write customer A | Both allowed and denied cases |
| Limits/retry | Invalid input rejected; exact retry does not duplicate data | Payload identity and response statuses |
| Erasure | Live source/dependents removed; replay blocked | Tombstone receipt and backup procedure |
| Recovery | Fresh restore preserves data and scope; jobs requeued explicitly | Restore output and a post-restore read |
| Load | Agreed workload within agreed resource budget | Measured latency/error/disk/model usage |

The repository's live regression suite is supporting evidence, not a replacement
for these customer/environment-specific checks. It uses synthetic data and does
not certify arbitrary load, regulatory compliance or years of uninterrupted use.

## Operations and commercial boundary

Track request latency/errors, queue age/failures, extraction usage, database/disk
growth and restore results. The alpha has request logs and some per-job model
usage, not a complete billing meter or metrics dashboard. CPU/GPU time, storage,
backup and operator effort still cost resources even with a local model.

Suggested future offer structure: a development evaluation, a supported private
pilot, a private deployment with agreed capacity/support, then managed usage tiers.
Do not publish prices or sell API keys as subscriptions until entitlement,
metering, quota enforcement and invoicing are implemented and terms approved.

Upgrade procedure: freeze writes for the agreed window, take a verified backup,
validate target schema compatibility, run migration rehearsal, start API/workers,
run acceptance smoke, then reopen traffic. An older binary must not be started
against a changed schema without compatibility checks. Current `init-db` is
additive bootstrap, not a general versioned migration framework.
