# Web and terminal integration — stages 2–4

This delivery is a runnable reference integration for Brain Memory / Remnexa.
A real React task application records approved browser observations, commits
business changes in PostgreSQL and delivers those results through a durable
server outbox. It uses the same activity service as the public REST API.

It is a local alpha. The two sample employees and three initial tasks are
synthetic; task changes, sessions, receipts, original evidence, persistence and
worker processing are real. The task workflow uses no LLM or paid provider.
The optional [Voice notes](VOICE.md) workflow runs a configured local speech model.

## Choose the correct integration boundary

| Customer surface | Integration |
|---|---|
| Your dashboard or website | TypeScript capture → your authenticated backend → Memory |
| Your business backend | Task transaction + outbox → scoped activity ingestion |
| A controlled terminal workflow | Explicit CLI result producer with a private server credential |
| A chatbot or agent | Existing REST source/journal integration; see the agent guide |
| A third-party SaaS, arbitrary desktop or browser application | Not automatically observed; connector/extension stages are still pending |
| MCP | Still planned, not a shipped endpoint |

An API key authenticates the calling service. A human is resolved separately from
an authenticated host account and a versioned identity mapping. Never insert a
Memory Bearer credential into JavaScript, localStorage or an HTML document.

## Run the reference workspace

Prerequisites: this monorepo's Python 3.14 environment; the existing PostgreSQL 17
runtime with FORCE RLS and a non-superuser/non-BYPASSRLS role; the Fabric transport
schema installed by the [operator runbook](OPERATIONS.md); Node 22.12 or later.
The verified environment used Node 24.15 and npm 11.12.

From the current worktree:

```sh
cd brain-memory
uv sync --frozen --extra server
cd web
npm ci --ignore-scripts
npm run build
cd ..
uv run --frozen python -m brain_memory.interfaces.capture_cli init \
  --directory /absolute/private/remnexa-workspace \
  --database-file /absolute/private/runtime-dsn --port 8822
uv run --frozen python -m brain_memory.interfaces.capture_cli serve \
  --directory /absolute/private/remnexa-workspace
```

Open **http://127.0.0.1:8822**. Use that exact host: `localhost` is intentionally
not an alias for the configured Host/Origin. The directory must be new for `init`.
It contains private server keys and configuration; do not commit or share it.
A second `serve` reads the same installation and retains its tasks and evidence.
`serve` uses the configured port; `--port` selects the port during initialization.
When installed from a wheel, supply `--frontend /absolute/path/to/web/dist`;
frontend assets are built from this repository and are not bundled into the wheel.

This reference host binds only to loopback. **Its synthetic member selector is
not production authentication. Do not expose it on the public network.** A real
customer integrates with its existing login, roles, tenant resolver and HTTPS.
The ordinary Memory server does not enable this demo login or these host routes.

## A complete demonstration

1. Choose Alice Morgan. Open **Prepare release notes**.
2. Change its state to **In progress**, then **Save task state**.
3. A successful transaction increments the task revision and writes an outbox
   record in the same commit. The UI separately reports delivery to Memory.
4. Open **Work memory**. Find `task.save` (UI observation) and `Task state saved`
   (backend result). Open **View evidence** to inspect the original and SHA-256.
   The explicit attempt and result share the operation/correlation ID.
5. Reload. The task revision and accepted originals remain persisted.
6. Pause capture, reload and resume. Pausing stops new browser capture; a backend
   task transaction still has its own authoritative outbox.
7. Sign out and choose Bob. His activity timeline does not reveal Alice's
   originals. The sample project task list is intentionally shared by both members.

The SDK's **Waiting to deliver** metric counts browser observations, not backend
outbox entries. The task notice distinguishes a committed business operation
from pending Memory delivery. A retryable Memory receipt must not produce a
"delivered" claim. `Sync memory` or the relay command retries the host outbox:

```sh
uv run --frozen python -m brain_memory.interfaces.capture_cli relay \
  --directory /absolute/private/remnexa-workspace
```

This is a bounded one-shot relay, not a background scheduler: it sends up to 50
host events and processes up to 100 Memory deliveries. `pending_host` is the
remaining count capped at 50. Repeat while it is nonzero; production needs its
own supervised relay scheduling and backlog monitoring. Accepted means persisted,
not proof that every downstream projection is already complete.

## Use the TypeScript capture component

The source lives in `web/sdk/`. `npm run build` emits a self-contained ES module
at `web/dist/sdk/capture.js`. It has no React dependency. It is not yet published
to npm. Import the source into your application, or serve the built module from
your own origin. This first policy is deliberately task-specific; extending it
requires matching reviewed allowlists on both client and server.

```ts
import { BrainCapture } from './sdk';

const capture = await BrainCapture.initialize();
capture.attachObject('release-notes');
const unsubscribe = capture.onStatus(status => renderCaptureStatus(status));
const unsubscribeSession = capture.onSession(session => clearOldUserViews(session));
await capture.track('ui.element_activated', { label: 'task.open' });
await capture.flush();
// On logout/login, after your host has changed its authenticated cookie:
await capture.sessionChanged();
// Cleanup at application teardown:
unsubscribe();
unsubscribeSession();
capture.dispose();
```

| API | Semantics |
|---|---|
| initialize({maxEvents?, maxBytes?, captureMessages?}) | One installation per page; validates capabilities and current host session |
| identify() | Revalidates server bootstrap, never accepts a client-provided person ID |
| attachObject(id) | Selects an explicitly authorized task reference for subsequent observations |
| track(type, data, operation?) | Filters a closed DTO before persistence; await completes the queue transaction |
| captureMessage({id, revision, sent_at, edited_at?, text}) | Explicit opt-in submitted message; online receipt, stable caller ID/revision for retry, host-owned author |
| flush() | Sends at most 20 queued observations per batch using the host session and CSRF token |
| pause() / resume() | Pauses capture; explicit preference survives reload and propagates between tabs |
| sessionChanged() | Clears former session content and broadcasts the identity change |
| onStatus / onSession | Subscribe to delivery counters and session-bound view changes |
| dispose() | Removes listeners/history wrappers; does not promise delivery on page exit |

Automatic capture recognizes `data-brain-action` on marked controls, marked
form submission, `data-brain-field="state"` on select elements and History API
navigation. `data-brain-private` excludes an element and its descendants.
Password fields, arbitrary values, DOM text, query strings, fragments, referrers,
headers and shell arguments are never collected. The SDK does not serialize
FormData. Marking an element does not authorize an arbitrary value or action.

Allowed labels: `task.open`, `task.save`, `task.state`, `task.form`, `page.view`,
`capture.pause`, `capture.resume`. Allowed routes: `/`, `/tasks`, `/memory`.
Allowed field: `state`; values: `open`, `in_progress`, `completed`. Objects must
be safe task identifiers. Unsupported fields are discarded during DTO construction;
unsupported types, labels, routes and values are counted as excluded.

Explicit message capture is available with `initialize({captureMessages: true})`.
The reference workspace's **Messages** view saves submitted notes and new revisions;
typing is not captured. Message submission is an online request, separate from the
IndexedDB event queue: the caller retains a stable ID, revision, timestamp and text
for an identical retry. Pause, sign-out and changed session epochs stop capture or
discard delayed responses. History shown in the reference view is session-local;
saved originals remain accessible through the API after reload. See the
[content guide](CONTENT_ORIGINALS.md) for upload, quotes and limits.

Activity tracking of media playback intervals, scroll/dwell, DOM replay, clipboard
capture and cross-application observation remain unimplemented. Voice recording,
transcription and original-segment playback are now available separately through
the [stage-4 integration](VOICE.md); they do not establish watched-time metrics.
Additional connectors are stage 5. No complete human activity coverage is claimed.

## Host contract and security

The reference host is in `interfaces/capture_host_http.py`. Production hosts can
implement the same routes behind their authenticated user session:

| Host route | Purpose |
|---|---|
| GET /api/bootstrap | Current server session epoch, opaque CSRF value and expiry |
| POST /api/capture | Closed UI batch plus epoch; host supplies account/namespace |
| GET /api/tasks | Shared reference project tasks |
| POST /api/tasks/{id} | Revision-checked, idempotent task mutation and transactional outbox |
| POST /api/memory/timeline | Current person's allowed originals with stable cursor |
| GET /api/memory/originals/{id} | Authorized original plus its evidence reference |
| PUT /api/messages/{id} | Explicit personal message revision; host derives author/conversation and rejects identity fields |
| GET /api/messages/{id}/revisions/{revision} | Session-authorized immutable message and evidence |
| POST /api/sync | Bounded reference relay and projection processing |
| POST /api/session, DELETE /api/session | Local synthetic identity selection and revocation only |

Host cookies are HttpOnly and SameSite Strict. Mutation routes require the exact
Origin and session CSRF token. The server rechecks the session and binds all
browser IDs to its epoch. Stale epochs cannot be relabelled as the new user.
Session locks order reads/ingestion relative to revocation. Configuration contains
separate backend, browser-ingress, operator and per-person reader credentials.
Production session cookies additionally require HTTPS/Secure and the customer's
actual identity and authorization adapter.

A `trusted_host_session: true` browser producer may resolve the **host-supplied**
account through the existing identity directory. Default false preserves unknown
browser identity. Even with an identified person, authority remains
`browser_observation`; it cannot certify a business transaction. Never give the
trusted host browser credential directly to an untrusted client.

A host mutation checks a revision and stable operation ID, then commits task,
sequence and outbox together. Retrying the same operation returns the prior
result. Reusing it with different input conflicts. Losing a Memory response
leaves the original outbox payload available for an identical retry.

## Offline, privacy and coverage boundaries

Default queue limit: **500 events or 1 MiB**, whichever is reached first. It can
be reduced, never increased beyond these reference limits. IndexedDB allocates
sequence and stores an event atomically. Web Locks coordinate append/session
changes and cross-tab delivery; BroadcastChannel refreshes session-bound views.

Accepted/duplicate receipts remove their exact IDs. Retryable errors retain IDs
with exponential retry delays, capped at 30 seconds plus up to 300 ms jitter.
Requests time out after 10 seconds. A 401/403 pauses delivery until re-identification.
Overflow rejects the new observation, persists a drop counter and skips that
sequence. Policy rejection is not silently retried. Malformed/mismatched receipt
sets cannot acknowledge queued observations.

Changing sessions explicitly discards prior unsent content and records its count.
It is never attributed to another employee. Paused capture intentionally creates
coverage gaps. Browser storage eviction, private browsing behavior, quota failures,
cleared site data or device loss can remove unacknowledged events. The UI exposes
known failures but cannot reconstruct arbitrary browser eviction history.
The application shell is not a PWA; a complete server outage may prevent loading
it. The event queue survives a reload when the host shell is available again.

## Explicit terminal producer

```sh
uv run --frozen python -m brain_memory.interfaces.capture_cli record-cli \
  --directory /absolute/private/remnexa-workspace \
  --object quality-check --exit-code 0 \
  --receipt-file /absolute/private/check-result.json
```

This command records the explicitly supplied result. It does not execute a shell
command or read terminal history, environment variables or arbitrary arguments.
A private receipt file is written **before** sending. Use the same file to retry;
it preserves the original event ID and timestamp. Use a new file for a new result.
The initial CLI producer has no verified human mapping (`person_id: null`), and
is visible to the operator, not automatically to Alice or Bob. Reporting an exit
code is not independent proof that the underlying business action succeeded.

## Verification and measured limits

`npm test` runs an isolated host on port 8823, unique PostgreSQL tenant and installed
headless Chrome. It does not use the interactive preview installation. Requires
the local test runtime/admin database from the Python test suite. Run:

```sh
uv run --frozen ruff format --check .
uv run --frozen ruff check .
uv run --frozen mypy
uv run --frozen pytest
cd web
npm run build
REMNEXA_TEST_SPEECH_CONFIG=/absolute/private/local-speech-config.json npm test
```

The complete 15-scenario suite requires the configured real speech provider. To
run only the 11 pre-voice capture/message scenarios, use
`npm test -- tests/capture.spec.ts`; that is not full voice qualification.

Measured after stage 3 on macOS arm64, Chrome 155.0.8059.85: SDK 15,110 bytes,
Node gzip 4,841 bytes. 100 observed events occupied 32,793 bytes. A measured run
had median durable append 0.30 ms, p95 0.50 ms, maximum 0.70 ms. Renderer task
time increased 21.058 ms and observed JS heap increased 2,606,320 bytes. These browser-process measurements
include test instrumentation, allocation and garbage-collection effects; they are
not isolated CPU consumption, a memory-leak proof or a production SLO.

The SDK needs IndexedDB, Web Locks, BroadcastChannel, AbortSignal.timeout and
crypto.randomUUID. Only the recorded Chrome environment is qualified here;
Safari, Firefox, mobile, embedded webviews and published package distribution
remain to be qualified. Backend scale, long-term retention and managed deployment
belong to later stages of the [full plan](../IMPLEMENTATION_STATUS.md).
