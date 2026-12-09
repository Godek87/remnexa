#!/usr/bin/env bash
# Run brain-memory checks in this project's own uv env, never an inherited one.
# Usage: scripts/test.sh [pytest args]   |   scripts/test.sh --all  (ruff + mypy + pytest)
set -euo pipefail
cd "$(dirname "$0")/.."
unset VIRTUAL_ENV
if [[ "${1:-}" == "--all" ]]; then
  shift
  uv run ruff check . && uv run ruff format --check . && uv run python -m mypy
fi
exec uv run python -m pytest -q --tb=short "$@"
