# Remnexa (public, Apache-2.0)
Python 3.14 monorepo; uv. Site lives in private Godek87/remnexa-site.
- `brain-memory/` engine/server/CLI (see its CLAUDE.md); depends on `../brain-fabric`, `../brain-data` (path sources).
- SDK + MCP: `brain-memory/sdk/python` → PyPI `remnexa` (`remnexa[mcp]`, script `remnexa-mcp`); TS SDK `brain-memory/sdk/typescript`.
- Tests: `brain-memory/scripts/test.sh -q` (test_j02_extract needs a local model server).
- SDK build: `cd brain-memory/sdk/python && uv build`.
