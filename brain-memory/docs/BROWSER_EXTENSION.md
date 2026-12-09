# Browser extension: local task capture

Status: source-distributed Manifest V3 alpha. This adapter observes explicitly
marked tasks in the existing local Memory workspace. It does not record arbitrary
websites, page contents, screen video, keystrokes or background audio. It is not a
published Chrome Web Store package or a production identity provider.

## Install and try

1. Follow [Web/CLI integration](WEB_CAPTURE.md) to prepare PostgreSQL and a private
   database-connection file. Build the workspace from `brain-memory/web`:

   ```sh
   npm ci
   npm run build
   ```

2. Create a **new** reference host on an approved port. From `brain-memory`:

   ```sh
   uv run --frozen python -m brain_memory.interfaces.capture_cli init \
     --directory /private/tmp/remnexa-extension-demo \
     --database-file /path/to/private/database-connection-file --port 8825
   uv run --frozen python -m brain_memory.interfaces.capture_cli serve \
     --directory /private/tmp/remnexa-extension-demo
   ```

   Substitute your existing private connection-file path. The installation
   directory must not already exist. Initializing an installation creates its
   own synthetic tenant and server-side credentials. It does not modify an older
   installation or create paid resources. Existing host configurations have
   `extension_key: null` by default and reject this endpoint until explicitly
   configured; using new source code alone does not grant extension access.

3. In Chromium/Chrome open `chrome://extensions`, enable Developer mode and
   choose **Load unpacked**, selecting `brain-memory/web/dist/extension`.
   Open <http://127.0.0.1:8825> and sign in as Alice. Pause the workspace's own
   browser observer so the SDK and extension do not both observe the same click.
   They use distinct producers and are not cross-source deduplicated.
4. Open the extension popup. Select `http://127.0.0.1:8825`, enable **task
   observations**, then **Apply capture settings**. Capture is off by default.
   Open a task and change its state. The extension records UI observations;
   saving the task produces a separate authoritative backend business event.
5. Use **Sync queued observations** in the popup and **Sync memory** in the
   workspace. Open **Work memory** and inspect original evidence. Extension
   observations identify producer `host-extension` and authority
   `browser_observation`; a click is never proof that a business action succeeded.

The packaged allowlist contains only loopback ports 8823 (isolated tests), 8824
and 8825. One origin is enabled at a time. Chrome match patterns cannot restrict
ports, so the runtime also enforces these exact origins. Other hosts, subframes
and incognito are outside this adapter's scope. Authentication uses the existing
reference host's synthetic Alice/Bob switch; customer deployment must integrate
real host authentication before exposure beyond loopback.

## Capture and delivery contract

Only `ui.page_viewed`, `ui.element_activated`, `ui.field_changed` and
`ui.form_submitted` can be produced. The current allowlist covers the three
reference tasks, their predefined action names and state choices. Route events
contain only `/`, `/tasks` or `/memory` and require an attached task; query
strings and fragments are never queued. Passwords, textareas, editable content,
private-marked elements and untrusted synthetic DOM events are excluded. This
is semantic task instrumentation, not full browsing history or session replay.

The content script reconstructs a closed payload before IPC; the worker validates
it again before IndexedDB. Browser-provided account/tenant/person identifiers
cannot override the server's identity mapping. Application data cannot execute
instructions in the worker. There is no arbitrary URL fetch or generated code.

The worker keeps at most **500 events and 1 MiB of event JSON**. Overflow counts
are visible; dropped sequence numbers can later appear as gaps. Storage quota
failure is an error, not an acknowledgement. The durable guarantee begins when
the IndexedDB transaction commits: closing a tab before that commit can still
lose an in-flight observation. The extension is not a forensic recorder.

After a successful authenticated bootstrap, offline observations can queue under
that same opaque session epoch until its original expiry (30 minutes in the
reference host). A fresh page opened entirely offline has no established session
and does not capture. Session expiry prevents further capture; fresh authority
is required before upload. The service worker sees only epoch/expiry and sanitized
events, never the host cookie, CSRF token or Memory API credential. The same-origin
content bridge obtains current CSRF/session data immediately before delivery.

Delivery batches contain at most 20 events. Restart preserves stream, sequence
and event IDs; retries accept only an exact matching set of durable receipts.
An accepted/duplicate receipt removes the corresponding pending event. Retryable,
malformed or mismatched receipts never acknowledge it. Network backoff is persisted
and bounded at 30 seconds plus jitter. Manual Sync retries immediately. A worker
alarm retries opportunistically; Chrome suspension is not an SLA.

A live permitted tab is needed for delivery. Closing it leaves the bounded queue
pending. Lifecycle session refresh is not delayed by delivery backoff. A changed
session discards the former session's pending observations instead of assigning
them to another person. An HTTP 401/403 during delivery clears pending observations
and disables capture until explicit re-enablement. Switching host or disabling
capture also discards pending data, with visible counts. Reapplying identical
settings preserves the queue. Counts are local receipts/losses, not global usage
billing or a claim of complete user activity.

## Verification and limits

`npm run test:extension` runs the actual unpacked MV3 package in a fresh persistent
Chromium profile against a separate PostgreSQL test tenant. It does not install the
extension in your personal browser. Tests terminate a live service worker after
server commit, interrupt networking, change sessions, inspect persisted privacy
boundaries, exercise overflow and reject mismatched receipts. Backend tests also
verify exact-origin/CSRF checks, current grants, isolated reads and disabled legacy
configurations. See the [stage report](../../openspec/changes/add-memory-source-connectors/CODEX_REPORT.md).

No remote deployment, web-store signing, managed extension policy, multi-browser
qualification, full pointer/scroll replay or desktop capture is claimed here.
The browser adapter does not make stage 5 or the complete Memory product finished.
