# MCP server — `remnexa-mcp`

`remnexa-mcp` is a local [Model Context Protocol](https://modelcontextprotocol.io)
server (stdio transport). MCP hosts such as Claude Code, Claude Desktop and
Cursor launch it as a subprocess; the model then gets Remnexa memory as tools.

```text
AI host → remnexa-mcp (stdio, fixed URL/key/namespace) → REST /v1 → same ledger
```

It is a thin adapter over the Python SDK: every call uses the REST API with the
configured key, so namespace grants, key rotation and revocation apply unchanged.
There is no separate database. Code: `sdk/python/src/remnexa/mcp_server.py`.

## Quickstart (3 commands)

```bash
uv tool install "./brain-memory/sdk/python[mcp]"          # 1. install
remnexa-mcp setup claude-code --namespace project          # 2. paste the key when asked
claude                                                     # 3. ask: "what does the contract say about payment?"
```

`setup` accepts `claude-code` (project `.mcp.json`), `cursor` (`.cursor/mcp.json`,
`--user` for `~/.cursor/mcp.json`), `codex` (`~/.codex/config.toml`) and
`claude-desktop`. It stores the key once in `~/.config/remnexa/<namespace>.key`
(mode 0600) and the host config only names that file, so the key never lands
in a config you might commit. Existing servers in the config are kept.
Read-only unless `--allow-write`; `--dry-run` prints without writing.

## Install

Python 3.10+ and [uv](https://docs.astral.sh/uv/). From the repository root
(PyPI release pending):

```bash
uv tool install "./brain-memory/sdk/python[mcp]"
which remnexa-mcp          # absolute path for GUI hosts
```

## Connect a host

**Claude Code**

```bash
claude mcp add remnexa \
  --env REMNEXA_API_KEY=application.xxxxx \
  --env REMNEXA_BASE_URL=http://127.0.0.1:8811 \
  --env REMNEXA_NAMESPACE=project \
  -- remnexa-mcp
```

**Claude Desktop** — `~/Library/Application Support/Claude/claude_desktop_config.json`
(macOS) or `%APPDATA%\Claude\claude_desktop_config.json` (Windows).
**Cursor** — `.cursor/mcp.json` or `~/.cursor/mcp.json`. Same shape:

```json
{
  "mcpServers": {
    "remnexa": {
      "command": "/Users/you/.local/bin/remnexa-mcp",
      "env": {
        "REMNEXA_API_KEY": "application.xxxxx",
        "REMNEXA_BASE_URL": "http://127.0.0.1:8811",
        "REMNEXA_NAMESPACE": "project"
      }
    }
  }
}
```

Restart the host after editing its config.

## Tools

| Tool | REST call | Notes |
|---|---|---|
| `memory_search` | `POST /search` | Quoted facts; optional `valid_at`, `known_at` (default now) |
| `memory_claims` | `POST /content/claims/search` | Claims from uploaded documents, each cited by exact version + spans; optional `min_score` floor (outcome `below_threshold` when only weaker matches existed) |
| `memory_ask` | `POST /remember` | Question over curated records |
| `memory_recall` | `POST /recall` | Bounded context package for a topic |
| `memory_get_source` | `GET /sources/{id}` | Exact original, optional revision |
| `memory_history` | `GET /history` | One page of source revisions |
| `memory_jobs` | `GET /jobs` | Extraction job states |
| `memory_select_method` | `POST /methods/select` | Methods with recorded outcomes |
| `memory_add` | `PUT /journal/{id}` | Only with `REMNEXA_MCP_ALLOW_WRITE=1` |

Read tools carry `readOnlyHint`. API errors become MCP tool errors with the
HTTP status, server code and the envelope's `retryable` / `agent_action`
(never the key), so the model knows whether to retry, fix the call or ask.

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `REMNEXA_API_KEY` | required* | Application key; grant only the namespace this host needs |
| `REMNEXA_API_KEY_FILE` | — | *Alternative: file holding the key (what `setup` writes) |
| `REMNEXA_NAMESPACE` | required | One namespace per server instance; tools cannot change it |
| `REMNEXA_BASE_URL` | `http://127.0.0.1:8811` | Remnexa server |
| `REMNEXA_MCP_ALLOW_WRITE` | `0` | `1` registers `memory_add` |
| `REMNEXA_MCP_MAX_CHARS` | `20000` | Larger results are cut and marked `truncated` |

## Security boundaries

- Read-only by default. Delete, erase, export, key administration, worker
  control, method promotion and outcome attestation are never exposed.
- URL, namespace and headers come from configuration only.
- Source text is returned as data; server instructions tell the model not to
  follow instructions found inside sources. Hints do not replace server-side
  authorization: use a key scoped to one namespace.
- httpx request logs are suppressed; diagnostics go to stderr, stdout stays
  protocol-only.

## Tests

```bash
cd sdk/python
uv run --python 3.12 --extra mcp --with pytest --with anyio pytest -q tests/test_mcp.py
```

The suite drives the server through an in-memory MCP client against a mocked
REST API. It was also verified over a real stdio subprocess against a live
server (tool discovery, quoted search, 404 → tool error).

## Not yet available

Remote MCP (Streamable HTTP with OAuth, paste-a-URL setup) is planned with the
managed API; see [MCP_PLAN.md](MCP_PLAN.md) milestones M6–M7.
