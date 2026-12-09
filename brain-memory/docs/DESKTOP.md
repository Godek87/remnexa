# Explicit macOS foreground adapter — experimental S07-A

Transferred to main on 2026-10-25. Criteria were committed before implementation
in `1c68468`; see `openspec/changes/add-memory-source-connectors/DESKTOP_CRITERIA.md`.

The adapter observes only the application bundle ID and observation time after
explicit opt-in and allowlist matching. It never reads window contents, screen
images, keys, browser history or files. An observation does not establish human
attention or a completed business action. There is no installed daemon/autostart.

The existing ActivityMemory permissions, producer policy, receipts and deletion
rules remain authoritative. A private SQLite outbox retains exact event IDs and
sequence numbers until successful receipts are verified. Limits: 500 pending
observations, 1 MiB serialized payload; delivery batches contain at most 20 events.
Changing credentials, namespace or configuration cannot silently rebind a queue.

An operator must configure a desktop producer policy in the existing Memory
configuration and supply the matching explicit DesktopConfig. The default is
`enabled: false`; configuration itself does not issue permissions.

CLI entrypoint, using operator-supplied private paths:

```sh
python -m brain_memory.interfaces.desktop_cli status \
  --directory /absolute/private/customer \
  --source-file /absolute/private/desktop.json \
  --key-file /absolute/private/desktop.key \
  --outbox /absolute/private/desktop-queue \
  --namespace configured-namespace
```

`sample` performs one explicitly authorized probe; `flush` delivers the queued
observations; `status` inspects counters. `purge --confirm-drop` explicitly discards
pending events while retaining the sequence/discard counters. There is no public
OS API or separately installed `remnexa-desktop` console script yet.

Main verification: full Memory pytest **83 passed**, Ruff clean (158 files), strict
mypy clean (134 source files). The desktop tests cover bounded/prohibited probe
output, disabled/excluded capture, real PostgreSQL receipt/restart/erasure,
credential revocation, namespace isolation, exact receipt matching, private
filesystem, capacity and concurrent sequence allocation. The actual OS response
is replaced at the process boundary in these tests; real OS qualification D08
is **not completed by that test run alone**. Full S07/S08 remain open.

During integration the lint issue in the probe test was corrected and the OpenAPI
snapshot regenerated for additive `desktop.application_observed` and
`desktop_observation` enum values. Existing HTTP routes were not changed.

## Actual macOS qualification — 2026-10-25

The separate opt-in drill ran on macOS 26.4.1 arm64, Python 3.14.4:

```sh
.venv/bin/python -m research.qualify_desktop --allow-app com.microsoft.VSCode
```

It sampled the real `NSWorkspace.frontmostApplication`, accepted the explicitly
allowlisted bundle ID, persisted one observation in the private local queue,
reopened CLI processes, flushed into real PostgreSQL, reopened the customer
runtime, verified exact original evidence, then erased it and verified absence.
Only isolated synthetic tenant/identity data were used and cleaned up. The probe
did not read VS Code documents, keys, windows, images, files or activity contents.

Result: [qualification JSON](../research/DESKTOP_QUALIFICATION_2026-10-25.json).
The drill is operator-invoked and requires this host's OS/database permissions;
it is not a silently skipped cross-platform test. D08 is qualified for this
limited capability, not for other OSs, continuous attention or business success.
Current complete Memory backend regression: **98 passed**, strict mypy 141 files,
Ruff check/format 166 files. One existing upstream TestClient deprecation remains.
