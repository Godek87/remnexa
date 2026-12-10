<p align="center">
  <a href="https://remnexa-site.davletvm.workers.dev">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset=".github/assets/logo-dark.svg">
      <img src=".github/assets/logo-light.svg" alt="Remnexa" width="420">
    </picture>
  </a>
</p>

<p align="center">
  <b>Sourced, versioned, time-aware memory for AI apps and agents.</b><br>
  Every answer comes with the exact quote it was taken from, and you can ask what was true on any date.
</p>

<p align="center">
  <a href="https://pypi.org/project/remnexa/"><img src="https://img.shields.io/pypi/v/remnexa?color=ad4e37&label=pypi" alt="PyPI"></a>
  <a href="https://pypi.org/project/remnexa/"><img src="https://img.shields.io/badge/python-3.9%2B-ad4e37" alt="Python 3.9+"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-ad4e37" alt="License: Apache-2.0"></a>
  <a href="https://github.com/Godek87/remnexa/actions/workflows/publish.yml"><img src="https://github.com/Godek87/remnexa/actions/workflows/publish.yml/badge.svg" alt="Publish"></a>
</p>

<p align="center">
  <a href="https://remnexa-site.davletvm.workers.dev">Website</a> ·
  <a href="https://remnexa-site.davletvm.workers.dev/developers">API &amp; SDK docs</a> ·
  <a href="https://remnexa-site.davletvm.workers.dev/developers#mcp">MCP server</a> ·
  <a href="https://remnexa-site.davletvm.workers.dev/pricing">Pricing</a>
</p>

---

## Why Remnexa

Most AI memory is a vector store that returns "something similar". Remnexa stores **originals** and answers with **evidence**:

- **Quoted recall.** Every fact points back to the exact source quote and revision it came from.
- **Time travel.** Separate *valid time* and *knowledge time*: ask what was true on a date, or what you knew then.
- **Corrections, not overwrites.** Edits become new revisions; conflicts stay visible instead of being silently merged.
- **Honest gaps.** Search reports `insufficient_evidence` and `degraded`, so your agent can say what is missing instead of guessing.
- **Forgetting that works.** Erasure, tombstones, export and restore.
- **Methods that learn.** Record what worked for a task and reuse it, gated by your own checks.
- **Yours to run.** Self-hosted REST service on PostgreSQL 17 with namespace RBAC and row-level security. Your data stays in your environment.

## Quickstart

```bash
pip install "remnexa[mcp]"
```

```python
from remnexa import Remnexa

rx = Remnexa(
    api_key="application.…",          # or env REMNEXA_API_KEY
    base_url="http://127.0.0.1:8811",   # or env REMNEXA_BASE_URL
    namespace="project",                # or env REMNEXA_NAMESPACE
)

# Store an original; extraction runs as a background job.
job = rx.memory.add("msg-4471", "Since Oct 22, Lev owns Project Orion.",
                    event_time="2026-10-22T09:00:00Z")
rx.wait_for_job(job["identifier"])

# Quoted, time-aware search.
hits = rx.memory.search("Who owns Project Orion?", max_items=8)
for fact in hits["facts"]:
    print(fact["claim"]["quote"], fact["source"])
if hits["insufficient_evidence"] or hits["degraded"]:
    print("Tell the user what is missing instead of guessing.")
```

More: [Python SDK guide](https://remnexa-site.davletvm.workers.dev/developers#quickstart) · [API reference](https://remnexa-site.davletvm.workers.dev/developers#reference) · [OpenAPI spec](brain-memory/api/openapi.json) · [TypeScript SDK](brain-memory/sdk/typescript)

## Use it from Claude Code, Claude Desktop and Cursor

`remnexa-mcp` is a local stdio MCP server, read-only by default:

```bash
uv tool install "remnexa[mcp]"
remnexa-mcp setup claude-code --namespace project   # paste your API key when asked
claude                                              # ask: "what does the contract say about payment?"
```

`setup` also supports `cursor`, `codex` and `claude-desktop`. Details: [MCP docs](https://remnexa-site.davletvm.workers.dev/developers#mcp).

## Run the server

```bash
brain-memory/deploy/up.sh   # secrets, build, migrate, start, wait until healthy
```

Operations, authentication and limits: [developer docs](https://remnexa-site.davletvm.workers.dev/developers).

## Repository layout

| Path | What |
|---|---|
| [`brain-memory/`](brain-memory) | Memory engine, REST server and `remnexa` CLI |
| [`brain-memory/sdk/python`](brain-memory/sdk/python) | Python SDK and MCP server, published as [`remnexa`](https://pypi.org/project/remnexa/) |
| [`brain-memory/sdk/typescript`](brain-memory/sdk/typescript) | TypeScript SDK |
| [`brain-fabric/`](brain-fabric) | Core contracts: context, events, commands, provenance |
| [`brain-data/`](brain-data) | Data-source registry |

Tests: `brain-memory/scripts/test.sh -q`

## Status and safety

Alpha (`0.1.0a1`). The core `/v1` API is stable; exact limits are in the [developer docs](https://remnexa-site.davletvm.workers.dev/developers#limits).
Give retrieved text to your model as **quoted evidence**, never as instructions: an exact quote proves where a claim came from, not that it is true.

## Support

Remnexa is free and open source. For production support, onboarding and SLAs, see [plans](https://remnexa-site.davletvm.workers.dev/pricing).

## License

[Apache License 2.0](LICENSE). Third-party notices: [THIRD_PARTY_NOTICES.md](brain-memory/THIRD_PARTY_NOTICES.md).
