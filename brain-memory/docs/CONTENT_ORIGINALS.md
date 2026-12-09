# Messages, large text and resumable originals

Status: stage 3 local alpha, implemented behind the existing Brain Memory / Remnexa
REST and Fabric boundaries. This is original retention and exact evidence, not
an announcement of a production service or universal document understanding.

## Enable the server boundary

Existing short `/sources`, `/events` and `/journal` retain their contracts.
Content is opt-in. Add an operator-controlled binding to the relevant key in
`config.json`; merge these fields with that key's existing settings:

```json
{
  "credential_ref": "owner-hash",
  "grants": {
    "default": ["content_ingest", "content_read", "content_erase", "content_process"]
  },
  "content": {
    "default": {
      "producer": "customer-backend",
      "all_objects": false,
      "objects": [{"kind": "document", "identifier": "brief"}]
    }
  }
}
```

Run `remnexa init-db --directory /path/to/private-installation` explicitly, then
restart that installation. This adds checksum-versioned FORCE RLS tables; no
activity or legacy schema is replaced. Use the existing non-superuser,
non-BYPASSRLS runtime role. Keys remain in the backend SecretStore.

Each operation checks current credentials and its explicit grant. `read`,
`write` and `forget` alone grant no content access. Every object attached to an
original must be visible to the configured caller. Content object access is
independent of activity's person-directory rules. Source-reported participants
never grant access and do not establish authenticated human identity.

Publication additionally requires `all_objects: true` for an operator key; do
not grant that scope to ordinary client readers. Changing configured grants
requires restart; secret revocation/rotation is checked per operation.

## Upload and resume

Base: `/v1/namespaces/{namespace}/content`.

1. PUT `/assets/{identifier}` with an immutable manifest: `media_type`, `size`
   in bytes, full `sha256`, allowed `objects`, timezone-aware `captured_at`, and
   optional `language`. The server reserves space and returns `uploading`.
2. Split the original into **65,536-byte** chunks, except the last remainder.
   PUT `/assets/{identifier}/chunks/{index}` with base64 `data_base64` and that
   chunk's `sha256`. Zero-based chunks may arrive out of order. Exact repeats
   succeed; different bytes under the same index return 409.
3. GET `/assets/{identifier}` to recover the `received` indices after failure.
   Retry missing chunks using the same identifier and manifest.
4. POST `/assets/{identifier}/finalize`. Missing parts return 409. Incorrect
   full hash, invalid UTF-8 or recognized signature mismatch return 422.
   Failed finalization rolls back its text parts, ready flag and pointer.
5. Only `state: ready` has an evidence reference. Download individual chunks
   through GET `/assets/{identifier}/chunks/{index}` and verify the full hash.

Limits: 256 MiB per asset, at most 4,096 chunks; 1 GiB of reserved live original
bytes per namespace, including message revisions. The adapter currently uses
PostgreSQL `bytea`, not Brain Storage's future object-storage adapter. Reads and
verification iterate bounded chunks; files are not inserted into MemoryState.
Mutations use a namespace lock and existing database timeouts. This favors
correctness over throughput; multi-gigabyte/concurrent production workloads are
not qualified. Quota exhaustion returns 429.

A failed upload is retained for explicit resume or erasure. It is not silently
removed by a timer. Since both chunks and references are transactional PostgreSQL
rows, there is no acknowledged filesystem object with a missing database commit.
Cancellation/cleanup is explicit DELETE `/asset/{identifier}`. Tombstoned IDs
cannot be reused. If the supplied full checksum was wrong, erase that upload and
create a different ID with the corrected manifest.

Supported declarations include UTF-8 plain text, Markdown, CSV, JSON, PDF, PNG,
JPEG, WAV, MPEG audio, WebM audio, MP4 and opaque bytes. Only the four text formats
produce text windows. A PDF signature is not PDF parsing; an image signature is
not OCR. Basic signatures are checked for PDF/PNG/JPEG/WAV/WebM; other binary
formats are retained as declared. No full codec validation, malware scan,
transcription, OCR, video analysis or model extraction is claimed by this path.
Binary processing status is `unavailable`; complete bytes remain retrievable.

## Executable HTTP client

From `brain-memory`, with the server already running and the object allowed:

```bash
uv run --frozen python -m brain_memory.interfaces.content_client upload \
  --endpoint http://127.0.0.1:8811/v1/namespaces/default/content \
  --key-file /path/to/private-owner.token \
  --file /path/to/brief.md \
  --receipt /path/to/brief-upload.json \
  --media-type text/markdown --object-kind document --object-id brief
```

The mode-0600 receipt is saved **before transmission**. Re-run the identical
command to resume; it checks the current file's full hash before using the old
receipt. The key is never written into the receipt. The file bytes remain on
the caller's disk; this is not a hidden background uploader. HTTP failures exit
nonzero; retries are explicit and finite. Use HTTPS outside loopback.

The result prints the non-secret original receipt and evidence. Recover bytes:

```bash
uv run --frozen python -m brain_memory.interfaces.content_client download \
  --endpoint http://127.0.0.1:8811/v1/namespaces/default/content \
  --key-file /path/to/private-owner.token \
  --identifier ORIGINAL_ID --file /path/to/new-recovered.md
```

Download never overwrites an existing file and verifies the whole SHA-256.
Interrupted download leaves an incomplete output file; use a different output
path after inspecting/removing that incomplete local copy.

## Text manifests and exact quotes

GET `/assets/{identifier}/parts?after=-1` returns up to twenty windows; use the
last `index` as `after` for the next page until empty. Processor
`utf8-sentences-v1` prefers sentence/newline boundaries, uses a 3,000 UTF-8-byte
window budget and up to 128 code points of overlap. This is a conservative byte
budget, not an assertion that all models share a tokenizer.

`start` is inclusive, `end` exclusive, both measured in **Unicode code points**
in the untouched original. No Unicode normalization or translation occurs.
Offsets are not UTF-8 byte positions or JavaScript UTF-16 indices. Use
`Array.from(text)` when computing code-point intervals in JavaScript.

POST `/quotes/verify` accepts `source`, `start`, `end`, `quote` (up to 4,096
code points). The verifier reconstructs one interval from overlapping parts,
checks exact equality, and never relies on an LLM to approve the citation.
Quote identity is `(source kind, original ID, revision, hash, start, end)`;
different overlapping windows do not create different source claims.

`processing: text_manifest_ready` means windows are retained. It does **not**
mean the model has extracted facts, written a translation or understood the
original. These assets do not yet feed semantic `/search` or `/remember`.
Legacy curated capture rejects these unsupported evidence kinds, preventing
untracked copies that the current erasure path could not remove.

## Conversation revisions

PUT `/messages/{identifier}` with `conversation_id`, `thread_id`, `revision`,
`actor_kind` (`human`, `agent`, `system`, `tool`), reported `author`,
`participants`, optional `recipients`, `sent_at`, optional `edited_at`,
`reply_to`, `attachments`, `objects`, and exactly one of:

- inline `text`: at most 12,000 code points and 32,768 UTF-8 bytes; no NUL;
- `text_asset`: an exact evidence reference to a ready text original.

Metadata is bounded to 64 KiB. Include the conversation object in `objects`.
Attachment references must match ready originals and their access objects must
be included in the message access set. A reply targets an existing permitted
message in the same conversation. API IDs permit ASCII letters/digits/underscore/
hyphen, up to 96 characters.

Revision 1 creates a message. Later revisions are contiguous and include
`edited_at`; stable conversation/thread/author/kind/sent_at cannot change. An
exact older revision retry returns that historical original. Conflicting
revision contents or another producer's overwrite return 409. Readers request
an explicit revision at `/messages/{identifier}/revisions/{revision}`.
Responses include server `recorded_at`, API actor, `identity_basis:
source_reported`, original payload and exact `remnexa-message` evidence.

POST `/evidence/verify` resolves assets/messages by kind, revision and hash.
Historical retained message revisions are valid evidence for that version;
`current` here does not mean they supersede newer edits.

## Web SDK and reference workspace

New reference installations created by `capture_cli init` have scoped personal
note bindings. Existing installations require an explicit configuration update;
they do not silently receive new grants. Open **Messages**, submit a note and
edit it to see immutable versions with source references. The small UI history
shows this page session; originals remain in PostgreSQL after reload and are
available by explicit API identifier/revision. Unsaved page drafts do not survive
reload. It is a reference integration, not a full chat product.

```typescript
const capture = await BrainCapture.initialize({ captureMessages: true });
const submitted = {
  identifier: crypto.randomUUID(), // preserve this for retries
  revision: 1,
  sent_at: new Date().toISOString(),
  text: "The customer approved the revised delivery date.",
};
const receipt = await capture.captureMessage(submitted);
```

`captureMessage` is off by default and only sends explicitly supplied fields.
It does not read DOM text, scrape conversations or record typing. The trusted
host derives the personal conversation and author from the HttpOnly session,
checks CSRF/origin/epoch and calls Memory through server-held keys. Body-supplied
identity is rejected. An old account's delayed response is discarded.

Unlike the semantic UI-event queue, explicit message submission is currently
online request/receipt. On failure, preserve and retry the exact identifier,
revision, text and timestamps; there is **no claimed offline message queue**.
The reference UI retains the unconfirmed request in the page for retry.

## Lifecycle, erasure and backup

Finalization and message revisions atomically write canonical
`memory.content.ready` v1 pointer intents. POST `/publish` with the operator
process grant publishes up to 100 through existing Fabric EventTransport. A
lost publication acknowledgement retries the same event ID. Pointers contain
scope/reference/hash, never original text. Semantic processing remains
`not_performed`; it describes the generic original, not the separate speech job.
Optional real ASR, versioned transcripts and authorized playback are described in
[Voice memory](VOICE.md). PDF/image extraction remains unavailable.

DELETE `/message/{identifier}` removes all its live revisions and outgoing
asset dependencies but retains a tombstone. DELETE `/asset/{identifier}` removes
bytes, text parts, pending pointers and **all message revisions depending on it**,
conservatively tombstoning those messages. This can remove a message that also
has unrelated text. Separate retained attachments are not erased merely because
a message was deleted. Completed transport audit pointers have no text and may
remain; downstream consumers must resolve the live original before using them.

Erasure is transactional and releases reserved original bytes. Tombstones
retain identifiers, producer, digests and access keys; no original body remains.
It prevents stale webhook/upload/revision replay, including after process
restart. Offline backups are **not** erased by this operation. Archive v2 and
restore-time erasure reconciliation remain stage 7; legacy export/import refuses
content namespaces, even if bindings are later removed. Use an operator-managed
PostgreSQL backup with the current tombstone policy until then.
