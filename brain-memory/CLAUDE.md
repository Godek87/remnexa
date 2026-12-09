# Brain Memory
Python 3.14 + uv, FastAPI, PostgreSQL (FORCE RLS). Code: `src/brain_memory/{domain,application,infrastructure}`; tests: `tests/{unit,integration}`; SDKs: `sdk/{python,typescript}`; specs: `openspec/changes/`.
- Tests: `scripts/test.sh [pytest args]` (all checks: `scripts/test.sh --all`). The script drops an inherited
  `VIRTUAL_ENV` (e.g. Desktop/brainver3), which otherwise breaks the run. Manual equivalent, from `brain-memory/`:
  `env -u VIRTUAL_ENV uv run python -m pytest`.
- Never commit `deploy/deploy/` (backups with secrets).
