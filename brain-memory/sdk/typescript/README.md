# @remnexa/sdk

TypeScript/JavaScript client for the Remnexa temporal memory API.
Zero runtime dependencies (uses the global `fetch`), ESM, full type declarations.
Works in Node.js 20+, Bun, Deno and edge runtimes. Keep API keys server-side.

```bash
npm install ./sdk/typescript   # from the repository; npm release pending
```

```ts
import { Remnexa } from "@remnexa/sdk";

const rx = new Remnexa({ apiKey: process.env.REMNEXA_API_KEY, namespace: "project" });

const job = await rx.memory.add("msg-1", "Since Oct 22, Lev owns Project Orion.", {
  eventTime: "2026-10-22T09:00:00Z",
});
await rx.waitForJob(job.identifier);

const hits = await rx.memory.search("Who owns Project Orion?");
for (const f of hits.facts) console.log(f.claim.quote, f.source);

// What did we know on Oct 1? (nothing yet)
await rx.memory.search("Who owns Project Orion?", {
  validAt: "2026-10-01T00:00:00Z",
  knownAt: "2026-10-01T00:00:00Z",
});
```

## Configuration

| Option       | Env var             | Default                 |
|--------------|---------------------|-------------------------|
| `apiKey`     | `REMNEXA_API_KEY`   | required                |
| `baseURL`    | `REMNEXA_BASE_URL`  | `http://127.0.0.1:8811` |
| `namespace`  | `REMNEXA_NAMESPACE` | none (pass per call)    |
| `timeoutMs`  |                     | `30000` per attempt     |
| `maxRetries` |                     | `3`                     |
| `fetch`      |                     | `globalThis.fetch`      |

Idempotent calls retry on network errors and 408/429/502/503/504 with
exponential backoff and `Retry-After`. `methods.create`, `outcomes.create` and
`resolutions.create` are never retried.

## API

| Call | HTTP |
|------|------|
| `memory.add(id, text, { revision, eventTime, process })` | `PUT /journal/{id}` (or `/sources/{id}` with `process: false`) |
| `memory.search(text, { validAt, knownAt, maxItems, maxChars, semantic, graphHops })` | `POST /search` |
| `memory.ask(text, { validAt, knownAt, graphHops, maxNodes, query })` | `POST /remember` |
| `memory.recall({ validAt, knownAt, topic, kinds, maxItems, maxChars })` | `POST /recall` |
| `memory.forget(recordId)` | `POST /records/{id}/forget` |
| `memory.timeline({ start, end, knownAt })` | `GET /timeline` |
| `sources.get(id, { revision })` / `sources.delete(id)` / `sources.history(...)` | `/sources`, `/history` |
| `jobs.list({ after })`, `waitForJob(id, { timeoutMs, pollMs })` | `GET /jobs` |
| `methods.create(...)`, `methods.select(conditions)` | `/methods` |
| `outcomes.create(...)`, `resolutions.create(body)` | `/outcomes`, `/resolutions` |
| `namespaces.list()`, `iterHistory()` | `/v1/namespaces`, paged history |

Every method accepts `{ namespace }` to override the client default.
Times accept a `Date` or an ISO-8601 string with offset; omitted cuts mean "now".

## Errors

All errors extend `RemnexaError`. HTTP errors extend `APIStatusError`
(`status`, `body`, `requestId`): `AuthenticationError` 401,
`PermissionDeniedError` 403, `NotFoundError` 404, `RequestTimeoutError` 408,
`ConflictError` 409, `PayloadTooLargeError` 413, `UnprocessableEntityError` 422,
`RateLimitError` 429, `ServiceUnavailableError` 503, `InternalServerError` 5xx.
Network failures raise `APIConnectionError` (original error in `cause`).

## Development

```bash
npm install
npm test            # unit tests, mocked fetch (node --test runs .ts directly)
npm run typecheck
npm run build       # dist/*.js + .d.ts
REMNEXA_LIVE_URL=http://127.0.0.1:8812 \
REMNEXA_LIVE_KEY_FILE=~/remnexa-local/secrets/application.token \
REMNEXA_LIVE_EXTRACT=1 npm run test:live
```

Full guide with Python, TypeScript and cURL side by side: `developers.html` on the Remnexa site. Python-specific guide: `SDK_PYTHON.md` (developer docs).
