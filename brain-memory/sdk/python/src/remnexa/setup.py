"""`remnexa-mcp setup HOST`: register the MCP server with Claude Code, Cursor,
Codex or Claude Desktop.

The API key is never written into a host config: it goes to a 0600 key file
and the host config only names that file (REMNEXA_API_KEY_FILE).
"""

from __future__ import annotations

import argparse
import getpass
import json
import os
import shutil
import sys
from pathlib import Path
from typing import Dict, List, Optional

HOSTS = ("claude-code", "cursor", "codex", "claude-desktop")
SERVER = "remnexa"


def _command() -> str:
    found = shutil.which("remnexa-mcp")
    return str(Path(found).resolve()) if found else str(Path(sys.argv[0]).resolve())


def _desktop_config(home: Path) -> Path:
    if sys.platform == "darwin":
        return home / "Library/Application Support/Claude/claude_desktop_config.json"
    if sys.platform.startswith("win"):
        return Path(os.environ.get("APPDATA", str(home))) / "Claude/claude_desktop_config.json"
    return home / ".config/Claude/claude_desktop_config.json"


def target(host: str, *, user: bool, cwd: Path, home: Path) -> Path:
    """Config file a host reads; project-local unless `user` is set."""
    if host == "claude-code":
        return cwd / ".mcp.json"  # user scope lives in ~/.claude.json: use `claude mcp add -s user`
    if host == "cursor":
        return (home if user else cwd) / ".cursor/mcp.json"
    if host == "codex":
        return home / ".codex/config.toml"
    return _desktop_config(home)


def save_key(key: str, namespace: str, home: Path) -> Path:
    """Store the key once, readable only by this user."""
    path = home / ".config/remnexa" / f"{namespace}.key"
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as handle:
        handle.write(key.strip() + "\n")
    os.chmod(path, 0o600)
    return path


def merge_json(path: Path, command: str, env: Dict[str, str]) -> str:
    data = json.loads(path.read_text()) if path.exists() and path.read_text().strip() else {}
    if not isinstance(data, dict):
        raise ValueError(f"{path} is not a JSON object")
    data.setdefault("mcpServers", {})[SERVER] = {"command": command, "args": [], "env": env}
    return json.dumps(data, indent=2) + "\n"


def merge_toml(path: Path, command: str, env: Dict[str, str]) -> str:
    """Replace only our [mcp_servers.remnexa] tables; keep the rest verbatim."""
    lines = path.read_text().splitlines() if path.exists() else []
    kept: List[str] = []
    ours = False
    for line in lines:
        header = line.strip()
        if header.startswith("["):
            ours = header.strip("[]").startswith(f"mcp_servers.{SERVER}")
        if not ours:
            kept.append(line)
    while kept and not kept[-1].strip():
        kept.pop()
    block = [
        f"[mcp_servers.{SERVER}]",
        f"command = {json.dumps(command)}",
        "args = []",
        "",
        f"[mcp_servers.{SERVER}.env]",
        *(f"{name} = {json.dumps(value)}" for name, value in env.items()),
    ]
    return "\n".join([*kept, *([""] if kept else []), *block]) + "\n"


def main(argv: Optional[List[str]] = None, *, cwd: Optional[Path] = None, home: Optional[Path] = None) -> int:
    parser = argparse.ArgumentParser(prog="remnexa-mcp setup", description=__doc__)
    parser.add_argument("host", choices=HOSTS)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--base-url", default=os.environ.get("REMNEXA_BASE_URL", "http://127.0.0.1:8811"))
    parser.add_argument("--key-file", type=Path, help="existing key file (default: prompt or $REMNEXA_API_KEY)")
    parser.add_argument("--allow-write", action="store_true", help="also expose memory_add")
    parser.add_argument("--user", action="store_true", help="Cursor: user-wide ~/.cursor/mcp.json")
    parser.add_argument("--dry-run", action="store_true", help="print the config, write nothing")
    args = parser.parse_args(argv)
    cwd, home = cwd or Path.cwd(), home or Path.home()

    if args.key_file:
        key_file = args.key_file.expanduser().resolve()
    elif args.dry_run:
        key_file = home / ".config/remnexa" / f"{args.namespace}.key"
    else:
        key = os.environ.get("REMNEXA_API_KEY") or getpass.getpass("Remnexa API key: ")
        if not key.strip():
            parser.error("an API key is required")
        key_file = save_key(key, args.namespace, home)
    env = {
        "REMNEXA_API_KEY_FILE": str(key_file),
        "REMNEXA_BASE_URL": args.base_url,
        "REMNEXA_NAMESPACE": args.namespace,
    }
    if args.allow_write:
        env["REMNEXA_MCP_ALLOW_WRITE"] = "1"
    path = target(args.host, user=args.user, cwd=cwd, home=home)
    merge = merge_toml if args.host == "codex" else merge_json
    text = merge(path, _command(), env)
    if args.dry_run:
        print(f"# {path}\n{text}", end="")
        return 0
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    mode = "read-write" if args.allow_write else "read-only"
    print(f"remnexa: {args.host} → {path} ({mode}); restart the host to load it.")
    return 0
