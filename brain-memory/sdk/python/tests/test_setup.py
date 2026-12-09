"""`remnexa-mcp setup`: host configs name a 0600 key file, never the key."""

import json
import stat

from remnexa.setup import main


def test_cursor_merges_json_and_keeps_key_out(tmp_path, monkeypatch):
    monkeypatch.setenv("REMNEXA_API_KEY", "application.secret")
    cfg = tmp_path / ".cursor/mcp.json"
    cfg.parent.mkdir()
    cfg.write_text(json.dumps({"mcpServers": {"other": {"command": "x"}}}))
    assert main(["cursor", "--namespace", "project"], cwd=tmp_path, home=tmp_path) == 0
    data = json.loads(cfg.read_text())
    assert set(data["mcpServers"]) == {"other", "remnexa"}
    env = data["mcpServers"]["remnexa"]["env"]
    assert "application.secret" not in cfg.read_text()
    assert "REMNEXA_MCP_ALLOW_WRITE" not in env  # read-only unless asked
    key = tmp_path / ".config/remnexa/project.key"
    assert env["REMNEXA_API_KEY_FILE"] == str(key)
    assert key.read_text().strip() == "application.secret"
    assert stat.S_IMODE(key.stat().st_mode) == 0o600


def test_codex_replaces_only_its_toml_tables(tmp_path):
    key = tmp_path / "k"
    key.write_text("application.x")
    cfg = tmp_path / ".codex/config.toml"
    cfg.parent.mkdir()
    cfg.write_text('model = "o3"\n\n[mcp_servers.remnexa]\ncommand = "old"\n\n'
                   '[mcp_servers.remnexa.env]\nA = "1"\n\n[mcp_servers.other]\ncommand = "y"\n')
    args = ["codex", "--namespace", "ns", "--key-file", str(key), "--allow-write"]
    assert main(args, cwd=tmp_path, home=tmp_path) == 0
    text = cfg.read_text()
    assert text.startswith('model = "o3"')
    assert '[mcp_servers.other]\ncommand = "y"' in text
    assert 'command = "old"' not in text and 'A = "1"' not in text
    assert text.count("[mcp_servers.remnexa]") == 1
    assert 'REMNEXA_MCP_ALLOW_WRITE = "1"' in text


def test_dry_run_writes_nothing(tmp_path, capsys):
    assert main(["claude-code", "--namespace", "ns", "--dry-run"], cwd=tmp_path, home=tmp_path) == 0
    assert not list(tmp_path.iterdir())
    assert '"REMNEXA_NAMESPACE": "ns"' in capsys.readouterr().out
