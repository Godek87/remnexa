# Brain Memory / Remnexa customer documentation

Version: local alpha `0.2.0a1`. Reviewed against the implementation on 2026-10-25.

Brain Memory stores source history, retrieves quoted evidence and records reusable
task experience. **REST is the available customer integration. An API key is the
credential for it. A local MCP server (`remnexa-mcp`) adapts the same API for AI hosts; it is not another database.**

## Start here

| Your goal | Read |
|---|---|
| Install an explicit local Chromium task observer | [Browser extension](BROWSER_EXTENSION.md) |
| Record/upload audio, transcribe, correct and play cited segments | [Local voice memory](VOICE.md) |
| Retain messages, large text and resumable originals | [Original content and exact evidence](CONTENT_ORIGINALS.md) |
| Connect a real dashboard or explicit CLI producer | [Web/CLI integration and runnable workspace](WEB_CAPTURE.md) |
| Capture application actions and inspect activity receipts | [Activity integration](ACTIVITY_INTEGRATION.md) |
| Quarantine or erase a source object and prevent new-ID replay | [Activity object control and migration](OBJECT_CONTROL.md) |
| Track the complete activity/media delivery plan | [Implementation status](../IMPLEMENTATION_STATUS.md) |
| Connect an application and save the first event | [Client quickstart](CLIENT_QUICKSTART.md) |
| Understand every endpoint, response, limit and retry | [REST API reference](API_REFERENCE.md) |
| Create keys and isolate users/projects/applications | [Authentication and tenancy](AUTHENTICATION.md) |
| Add memory to an agent or chatbot | [Agent integration](AGENT_INTEGRATION.md) |
| Connect Claude / Cursor via MCP | [MCP server guide](MCP.md) · [design and roadmap](MCP_PLAN.md) |
| Install, run workers, export or restore | [Operations](OPERATIONS.md) |
| Deliver a pilot to a customer | [Customer onboarding](CUSTOMER_ONBOARDING.md) |
| Understand product sequencing and commercial delivery | [Owner roadmap in Russian](../../BRAIN_MEMORY_CLIENT_DELIVERY_PLAN_RU.md) |

## Availability

| Interface or product capability | Current status |
|---|---|
| REST `/v1`, JSON, Bearer API key | Implemented; local PostgreSQL integration tested |
| Key issue, rotation, revocation; namespace grants | Implemented through operator CLI/configuration |
| Source history, quoted search, outcomes and method selection | Implemented with documented limits |
| Text worker, legacy export/import, live-source deletion | Implemented for text; activity/content namespaces require a separate backup until archive v2 |
| Activity ledger, scoped timelines, receipts, person mapping and worker | Implemented; PostgreSQL and real HTTP/CLI tested; explicit allowlisted Web SDK available in source |
| Activity source-object quarantine, permanent erasure and bounded recovery | Implemented through privileged CLI; Activity migration 2 required; automatic upstream reconciliation remains pending |
| In-process Python service and Protocol adapters | Implemented for trusted Python 3.14 integrations |
| Python HTTP example | Runnable in this repository; not a separately published SDK |
| CLI | Operator tool and explicit activity result producer; not an end-user chat application |
| Local MCP / remote MCP | Local stdio server `remnexa-mcp` available; remote `/mcp` endpoint planned |
| MV3 extension | Implemented for approved local reference hosts; source-distributed, bounded task allowlist |
| TypeScript capture SDK | Implemented in `web/sdk`, browser-tested; not registry-published |
| Published Python HTTP SDK | Planned; repository HTTP example remains available |
| Managed public API, portal, billing, automatic subscription keys | Planned; no public service address or price is announced |
| Message revisions, resumable originals and large-text manifests | Implemented; explicit content API, HTTP client and opt-in captureMessage |
| Voice recording, original playback, local ASR and transcript revisions | Implemented; synthetic WAV English/Russian and Chrome WebM English qualified with real inference; documented limits apply |
| PDF/image/video understanding | Not implemented; original bytes can be stored, extraction remains unavailable |

Use a customer backend for browser/mobile applications. Keep the service key on
that backend. An agent framework, programming language or model can use the same
REST contract; support for a particular host is only claimed after its own test.

The [live schema](http://127.0.0.1:8811/openapi.json) is available when the local
server runs. [openapi.json](openapi.json) is a generated, secret-free snapshot for
review and client tooling. API and package versions are separate: `/v1` is the
HTTP family; `0.2.0a1` is the package version.

Additional source integrations: [connector guide](CONNECTORS.md). Stage 5 remains in progress.
