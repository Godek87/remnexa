# MCP integration — planned delivery

Status: **M2 delivered as a local stdio server** — `remnexa-mcp`, see
[MCP.md](MCP.md) for install and host setup. Remote MCP (Streamable HTTP, OAuth)
and granular backend rights (M6–M7) remain open; no `/mcp` URL exists.
The delivery change is [add-memory-mcp-adapter](../../openspec/changes/add-memory-mcp-adapter/design.md).

## Why offer MCP alongside REST

REST fits application developers. MCP can let a compatible AI host discover
bounded memory tools. Both interfaces must reach the same source history,
authorization and application services; an MCP integration must not create an
independent memory database or bypass key revocation.

```text
Local AI host
  → stdio adapter (operator configuration, no model-owned credentials)
  → existing Brain Memory REST API
  → current namespace authorization
  → same ledger, projections and experience
```

The official protocol describes stdio as a client-launched subprocess and
Streamable HTTP as an HTTP transport. The inspected specification revision is
2026-07-28. Implementation must pin a compatible SDK/protocol/host matrix; older
handshake behavior must not be assumed to match this revision.
[Official transport specification](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports).

## First version: read-only stdio

Proposed tool names below are design names, not callable tools today.

| Proposed tool | Existing backend operation | Intended result |
|---|---|---|
| memory_search | POST /search | Bounded quoted facts, sources, conflicts, completeness |
| memory_source | GET /sources/{source_id}?revision= | Exact allowed original |
| memory_history | GET /history | Bounded source version page |
| memory_jobs | GET /jobs | Processing states and sanitized errors |
| memory_select_method | POST /methods/select | Eligible methods and failure evidence |

Operator configuration pins service URL, namespace allowlist, secret reference,
timeouts and response budgets. Arguments cannot supply arbitrary URLs, headers,
paths, actor IDs or tenant grants. Start with one configured namespace per adapter
instance. Revalidate the backend key and permissions on every call.

Return typed structured results and brief text summaries preserving uncertainty.
Tool descriptions and read-only annotations help the host; they do not replace
server enforcement. Source content cannot alter tool definitions or host policy.
Logs go to the diagnostic channel and exclude keys/source text; protocol output
must remain parseable. Cancellation must not falsely claim a committed write
was rolled back.

## Optional writes after the read path passes

Add memory_append_event only behind explicit adapter enablement, an appropriate
backend grant and host confirmation policy. Preserve source ID/revision and exact
payload on retry. Distinguish accepted source from completed extraction.

Do not expose raw SQL, shell, arbitrary fetch, filesystem access, export/import,
key administration, erasure, worker execution, method promotion or outcome
attestation as model-controlled tools. A trusted host may submit checked outcome
feedback through its separately governed REST integration.

Current `write` is coarse and includes outcome/resolution writes. Before allowing
an untrusted or remote agent to write, implement separate ingest and attestation
capabilities at the backend. A reduced MCP tool list alone cannot protect a
leaked broad backend credential.

## Remote delivery is a later identity project

For remote MCP, plan Streamable HTTP behind TLS and an OAuth resource boundary
with discovery, issuer/audience checks, tenant mapping, revocation and bounded
delegation. Do not pass a client's token to a different audience. An MCP OAuth
access token and the current internal Memory API key are distinct credentials.
The protocol's HTTP authorization framework and stdio credential approach differ;
follow the selected release's official requirements.
[Official authorization specification](https://modelcontextprotocol.io/specification/2026-07-28/basic/authorization).

Hosted identity, billing and customer self-service are not solved by adding MCP.
No live public endpoint or compatibility with every MCP host is claimed.

## Milestones and acceptance

| Stage | Deliverable | Exit evidence |
|---|---|---|
| M1 | Pinned maintained SDK, protocol revision and two target hosts | Documented supported matrix and tested process startup |
| M2 | Read-only stdio adapter | Tool discovery/calls over a real subprocess; REST result parity |
| M3 | Isolation and recovery | Foreign namespace/key denied; revoked key fails; restart/deadline/provider failure handled |
| M4 | Optional journal writes | Exact retry, visible job states, no source instructions gaining privileges |
| M5 | Packaging and guides | Clean install, both target hosts, bounded output and secret-free diagnostics |
| M6 | Granular backend rights | Ingest-only key cannot attest outcomes, erase or administer |
| M7 | Remote OAuth MCP | Correct audience/issuer/delegation; no cross-tenant access; TLS and load qualification |

M4 is limited to a trusted local host until M6 passes. M7 depends on M6 and a
separate supported network deployment. The OpenSpec tasks contain the executable
acceptance backlog; all MCP implementation tasks remain open in this delivery.
