# Connect your application

## What the operator gives you

You need four items: service base URL, namespace alias, an API key delivered
through a private channel, and the actions granted to that key. The current
local URL is `http://127.0.0.1:8811`. A remote HTTPS URL must be provisioned by
your operator; this repository does not provide a hosted service.

The key is an opaque string including its prefix, for example `application.…`.
Send the **complete** value as `Authorization: Bearer <key>`. It is not an OpenAI
key, a JWT you construct yourself, or a subscription number. Your application
does not need the database password. Namespace aliases come from the operator;
you cannot create tenants by adding a field to a request.

For a browser/mobile product:

```text
Your authenticated user → your backend → Brain Memory REST API
                              │
                       private API key
```

Do not embed this long-lived key in frontend bundles, URLs or user messages.

## Run the existing complete example

First follow [Operations](OPERATIONS.md) to start PostgreSQL, the API, a configured
local model and a worker. For the development instance already initialized in
this repository, run from `brain-memory`:

```sh
uv run --frozen python examples/local_memory_demo.py \
  --url http://127.0.0.1:8811 \
  --key-file .local-demo/owner.token \
  --output /private/tmp/remnexa-client-example.json
```

This is a synthetic operator demonstration. It uploads an event, processes one
queued item, searches with the real local model, executes a Decimal calculation,
registers its outcome and selects a successful method. It uses namespace
`default`; ordinary applications should receive their own limited keys, not the
demo owner key. On identical repeat, a completed extraction is reused. If your
worker already consumed the item, `/process` may return `null`; that is normal.
Inspect the target job's state, not just this processing response.

For an arbitrary customer namespace, use the request sequence below.

## HTTP sequence

All examples use `default`; replace it with your granted alias. Set
`Content-Type: application/json` for JSON bodies. Curl can read the authorization
header from a private file so the secret is not put in a shell argument:

```sh
curl --fail-with-body \
  --header @/absolute/private/remnexa.headers \
  http://127.0.0.1:8811/v1/namespaces
```

The operator-created, mode-0600 `remnexa.headers` contains one line:
`Authorization: Bearer <complete actual key>`. This is a separate client secret
file, not a server digest file. Never commit it. The CLI emits `owner.token`, not
this curl header file; construct the header in your secret-management workflow.

### 1. Persist an event

`PUT /v1/namespaces/default/journal/project-orion`

```json
{
  "revision": 1,
  "text": "Mira owns Project Orion. Its recovery code is cobalt-731.",
  "event_time": "2026-10-01T09:00:00Z"
}
```

A successful response is HTTP **200** and a job object containing `identifier`,
`source`, `state`, `attempts` and `error`. New work normally has `state: pending`.
The original has been persisted; extraction is not necessarily complete. Save
the returned job ID and your exact original request. Repeating the same source
ID/revision/text/event time is safe. Changing the content at the same revision
returns 409; a correction needs a higher revision.

### 2. Wait for extraction

Run the operator worker in a separate process. Poll
`GET /v1/namespaces/default/jobs`, finding the returned job ID. This is a paginated
list, not `GET /jobs/{id}`. Start with a one-second interval, back off, and stop at
an application deadline. Polling consumes the same request budget as other calls.

`pending`/`running` means work remains. `completed` means projection commit
finished, even if the model extracted zero claims. `failed` has a sanitized error;
show it, retain the original, fix the underlying cause, then re-send the identical
PUT to retry. A request timeout is not proof that its original was not saved.

### 3. Recall evidence

`POST /v1/namespaces/default/search`

```json
{
  "text": "Who owns Project Orion and what is its recovery code?",
  "valid_at": "2026-10-22T00:00:00Z",
  "known_at": "2026-10-22T00:00:00Z",
  "semantic": true,
  "max_items": 8,
  "max_chars": 12000,
  "graph_hops": 1
}
```

The dates above illustrate the shape. For current recall, compute both values
from current UTC **after ingestion/processing**; do not copy an old `known_at` and
expect later observations to appear. Future `known_at` is rejected. For historical
questions choose the intended event and knowledge cuts deliberately.

Read `facts[].claim.quote` and `facts[].source`, plus `conflicts`, `truncated`,
`degraded` and `insufficient_evidence`. The result is evidence for your application
or model, not a guaranteed final answer. `semantic: false` avoids query-expansion
model calls; it still searches previously extracted facts. It does not extract
facts from raw originals automatically.

### 4. Open the exact original

Use the `ref` and `revision` returned in `source`:
`GET /v1/namespaces/default/sources/project-orion?revision=1`.
Show the quote and source version alongside a generated answer.

### 5. Correct, preserve and remove deliberately

Upload revision 2 for a correction. Revision 1 remains in authorized history.
Use `GET /history` for source versions. For deliberate erasure use
`DELETE /sources/project-orion` with a key granted `forget`; it removes the source
and dependent live data and prevents reuse of that source ID. The older curated
`/records/{id}/forget` only excludes a record from recall.

## A good first customer acceptance scenario

Save a synthetic project preference, wait for its job, recall it with a citation,
restart the client, recall again, correct it, query the earlier state, and prove
another namespace cannot read it. Then run the method/outcome example. Keep real
customer ingestion for the operator-approved data scope.

If something fails, use [errors and retries](API_REFERENCE.md#errors-and-retries)
and include the response `X-Request-ID` when reporting the problem. Never send
your API key as part of a support transcript.
