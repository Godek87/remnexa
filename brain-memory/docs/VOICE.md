# Local voice memory — stage 4

The current delivery runs real local ASR on an uploaded original, persists transcript
revisions, supports lexical lookup and keeps exact audio references. The reference
workspace records audio with explicit microphone permission, uploads existing files,
plays original segments and saves corrections as new revisions. These paths were
tested in Chrome with real local inference and synthetic speech. This is a local
alpha, not a claim of production speech accuracy or complete long-term memory.

## Open the working example

The prepared local installation is available at **http://127.0.0.1:8824** while its
server is running. Choose Alice, then **Voice notes**. For a repeatable example:

1. Upload `tests/fixtures/speech/english.wav` and select English.
2. Choose **Save original & queue transcript**. A checksum-verified original and
   a queued job are separate receipts; neither means speech recognition finished.
3. Choose **Process queued audio**. The configured local CPU model runs now.
4. Play a segment, search `delivery`, and open its original audio interval.
5. Choose **Correct transcript**, change a segment, and save a new revision.
6. Reload and reopen the recording. Use **Read version** to inspect revision 1.
7. Sign out and choose Bob: Alice's audio and text are not available to him.

Alternatively, choose **Record voice**, allow the microphone, speak, and stop.
Recording is explicit, limited to five minutes and discarded if interrupted or
the session changes. Unsaved audio stays in memory, not in an offline upload queue.
The UI retains only the last 20 recording IDs/revision numbers per member in local
storage. Originals and transcript revisions live in PostgreSQL. Clearing browser
storage removes those navigation pointers, not stored originals; known IDs and
authorized search remain usable through the API. Audio/transcript text and API keys
are not persisted in that pointer list.

The reference host uses synthetic identities and must stay on loopback. It is a
working integration example; customer login must be supplied by the customer's
authenticated host. No cloud resources or paid transcription calls are created.

## Start a new reference workspace

Follow the prerequisites in [Web/CLI setup](WEB_CAPTURE.md), then from `brain-memory`:

```sh
uv sync --frozen --extra server
cd web
npm ci --ignore-scripts
npm run build
cd ..
uv run --frozen python -m brain_memory.interfaces.capture_cli init \
  --directory /absolute/private/voice-workspace \
  --database-file /absolute/private/runtime-dsn --port 8824
# Add the local_speech object described below to voice-workspace/config.json.
uv run --frozen python -m brain_memory.interfaces.capture_cli serve \
  --directory /absolute/private/voice-workspace
```

`init` requires a new directory and creates its own isolated tenant, private keys
and tables in the existing configured PostgreSQL runtime. It does not install or
start PostgreSQL. The module command above is the actual entry point; there is no
installed `remnexa-host` executable. `serve` reads the port from `host.json`.

Existing reference installations are not silently granted new permissions. Their
configured operator key needs `content_read`, `content_process`, and a content
binding with `all_objects: true` for the explicitly assigned host namespace. Back
up the private config, apply additive tables using `remnexa init-db`, and restart.
Use a new reference installation if you do not want to change existing grants.
The ordinary `remnexa serve` below exposes the service API, not this browser host.

## Installation and limits

Reuse the [content installation, grants and resumable upload](CONTENT_ORIGINALS.md).
Apply the additive speech tables before starting the updated server:

```sh
uv run --frozen remnexa init-db --directory /absolute/private/installation
uv run --frozen remnexa serve --directory /absolute/private/installation --port 8824
```

Choose a free port. This does not start a background ASR scheduler. A supervisor
or authorized operator invokes `POST .../speech/process-one` for one job at a time.
A job receipt means queued durably, not transcribed. Use a client timeout allowing
the configured decode/inference budgets; an interrupted response can be checked
through its stable request ID.

Accepted ASR formats: WAV, MP3, WebM audio; explicit language `en` or `ru`, one audio
stream, up to eight source channels, 32 MiB compressed bytes and ten minutes of
decoded audio. The adapter normalizes a private copy to mono 16 kHz PCM, preserving
the original. Sample rate/channel metadata and measured decoded duration accompany
the result. Model intervals are estimates in original audio milliseconds, not
verified word boundaries or speaker identity.

Qualification covers synthetic English/Russian WAV and Chrome-generated English
WebM/Opus. The MP3 decoder path is implemented but has not been qualified in this
delivery. Other browser/platform/language combinations remain unqualified. A valid
container can still fail inference: an observed clipped WebM utterance produced a
timestamp 20 ms beyond its decoded duration. Strict validation rejected it without
clamping or inventing evidence; the playable original remained available. Silence
also failed qualification rather than producing a fabricated successful transcript.

Default budget: four CPU threads, one inference per provider instance, 30 seconds
each for probe/decode, 180 seconds for inference. Configuration limits are eight
threads, 60 seconds probe/decode and 600 seconds inference. Multiple server
processes have separate concurrency slots; deployment must bound process count.
A job lease lasts 15 minutes. Expired work is recoverable; stale leases cannot commit.
At most three attempts per request and 1,000 retained requests per namespace.
Transcript bytes consume the existing 1 GiB content reservation budget.

## Optional local provider

No runtime/model is downloaded automatically. The qualified baseline is
[whisper.cpp v1.8.7](https://github.com/ggml-org/whisper.cpp/tree/v1.8.7), commit
`48f628a84833905ee4a0658ee6d4a5c915ce1997`, built for CPU, with
[Whisper base multilingual](https://huggingface.co/ggerganov/whisper.cpp), file
`ggml-base.bin` (148 MB), revision `5359861c739e955e79d9a303bcbc70fb988958b1`.
Local FFmpeg/ffprobe 8.1.1 were used. This is an optional backend, not an Ollama
text-model endpoint. Only these measured language/format paths are claimed here.

Example explicit model download:

```sh
hf download ggerganov/whisper.cpp ggml-base.bin \
  --revision 5359861c739e955e79d9a303bcbc70fb988958b1 \
  --local-dir /absolute/private/asr-models
```

Operator configuration adds `local_speech` to `config.json`. It contains four
`PinnedFile` objects (`executable`, `ffmpeg`, `ffprobe`, `model`), each with an
absolute `path` and expected `sha256`; plus `runtime_version`, `model_name`,
`model_revision`, `threads`, `timeout_seconds`, `decode_timeout_seconds`.
`docs/openapi.json` describes request payloads; server configuration is the closed
`LocalSpeechConfig` in `infrastructure/speech_process.py`. Hash the installed files
and record their provenance; do not derive executable paths/options from a document
or transcript. The qualification artifact records public digests, not private paths.
Binary digests do not pin every dynamic system library; deploy in a controlled runtime.

The adapter verifies pinned files before and after inference, invokes closed argument
lists without a shell, permits local media protocols only and removes private work
files at completion/failure. Native decoders are not a complete hostile-media OS
sandbox; production deployment still needs a constrained process/container runtime.
Already-running inference may retain its private copy until completion/timeout;
erasure/revocation prevents publishing its result. No immediate GPU/process memory
scrubbing, biometric recognition or model unlearning is claimed.

Absent/mismatched files produce `unavailable`; readiness reports speech degradation
without pretending the original was lost. Storage/schema readiness remains separate
from model availability and does not qualify the whole processing pipeline.

## Permissions and workflow

Use existing `content` object bindings. The uploading producer needs
`content_ingest` and `content_read`. Requests/corrections require the asset's original
producer binding. A separate worker needs `content_process`, `content_read` and
`all_objects: true` for its explicitly granted namespace. Legacy read/write grants
confer no speech access. No browser receives a Memory API key.

1. Upload the original through `/content/assets/{id}`, chunks and finalize. The
   content receipt's generic extraction field remains separate from speech job state.
2. PUT `/speech/requests/{stable_id}` with `{"asset_id":"recording","language":"en"}`.
   Exact retries recover the same job; a different source/language conflicts.
3. POST `/speech/process-one` with the worker key. Poll GET `/speech/requests/{id}`.
   States: queued, processing, completed, failed, unavailable. Failure retains audio.
4. GET `/speech/transcripts/{asset_id}/revisions/{revision}` for exact persisted text,
   source SHA-256, decoder/model identity, intervals and knowledge timestamp.
5. GET `/speech/search?query=delivery&after=` for current authorized lexical matches.
   This is case-insensitive literal substring search, not semantic understanding.
   Each page contains the first matching segment from at most ten assets. Continue
   with `after` equal to the last returned asset ID; read the transcript for all segments.
   Search scans current transcript JSON; high-volume indexing remains unqualified.
6. Use the returned `audio` EvidenceRef and checked original chunk API to recover
   playback bytes; `segment.start_ms/end_ms` identifies the model-estimated interval.
   The reference-browser player uses a cookie-authenticated, session-bound original
   URL with byte ranges. The public API's chunks remain the service integration.
7. POST `/speech/transcripts/{asset_id}/corrections` with `expected_revision`, stable
   `request_id` and validated segments. A new revision preserves old text and actor.
   `source_correction` means an authorized producer supplied it, not independently
   authenticated human review. Model provenance remains attached to the base result.
8. POST `/speech/evidence/verify` with a transcript EvidenceRef. Superseded revisions
   are stale; unauthorized/erased source evidence is denied even for historical reads.
9. POST `/speech/requests/{id}/retry` explicitly retries failed/unavailable work while
   attempts remain. Restore the missing provider first. No silent endless retry loop.

Each completion/correction atomically records a `memory.content.ready` pointer intent.
The existing `/content/publish` publishes it through Fabric. Erasure removes transcript
revisions, speech jobs and their pending pointers in the original asset transaction.
Published audit pointers contain no transcript text and must resolve current evidence.
Offline backups and archive-v2 erasure reconciliation remain stage 7. Legacy v1 export
continues to be blocked for content namespaces.

Transcripts are model output, not established facts. No emotion, personality,
productivity or authenticated person identity is inferred. They do not automatically
enter journal facts/summaries; that dependency/invalidation integration is stage 6.

## Reference-host routes and recovery

All `/api/voice` routes use the existing host session. Mutations require its CSRF
token and exact Origin. `X-Host-Epoch` binds requests to the current session; the
audio element uses the epoch in the URL plus the HttpOnly cookie. That epoch is not
a credential. Author, producer and object scope come from the host, never the form.

| Route under `/api` | Purpose |
|---|---|
| PUT /voice/{id}; GET /voice/{id} | Begin or recover the same original upload |
| PUT /voice/{id}/chunks/{index}; POST /voice/{id}/finalize | Checksummed 64 KiB chunks and complete receipt |
| PUT/GET /voice/{id}/request | Queue or inspect the same durable ASR request |
| POST /voice/{id}/process | Run one shared namespace queue job with the private host operator |
| POST /voice/{id}/retry | Explicitly requeue eligible failed/unavailable work |
| GET /voice/{id}/transcripts/{revision}; POST /voice/{id}/corrections | Read or append an immutable revision |
| GET /voice-search?query=delivery&after= | Authorized literal text matches |
| GET /voice/{id}/audio?epoch=… | Stream original audio; current authority checked per chunk |

The process button can advance another already queued job; only the triggering
member's own status is returned. Refresh or run the next job if yours is still
queued. This explicit reference operator is not a production worker scheduler.
Upload retries reuse the same manifest and skip acknowledged chunks. Discarding a
local draft does not erase partially stored server chunks; authorized source erasure
is a separate operator API operation. Browser reload does not retain an unsent file.

Streaming is bounded to 64 KiB source chunks and at most 1 MiB per range response.
Logout or revocation prevents subsequent reads; bytes already delivered to a browser
cannot be recalled. Session changes stop local playback and discard delayed data.
Invalid/failed ASR never removes a verified original or becomes a successful result.

## Reproduce qualification

```sh
uv run --frozen python -m research.qualify_speech \
  --config /absolute/private/local-speech-config.json \
  --output /absolute/private/speech-measurements.json
cd web
REMNEXA_TEST_SPEECH_CONFIG=/absolute/private/local-speech-config.json npm test
```

The config is a `LocalSpeechConfig` object, not the entire server config. The harness
uses unique synthetic tenants and real local PostgreSQL plus HTTP/ASR. It verifies
upload, processing, restart, exact original recovery, lexical retrieval, correction
and erasure. Fixtures and references live in `tests/fixtures/speech/`. No skip/mock
substitutes for recognition. [Measured results](../research/SPEECH_QUALIFICATION.md)
separate this real run from deterministic fault/authorization tests.
