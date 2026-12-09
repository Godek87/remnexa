"""Explicit real macOS → CLI → PostgreSQL qualification on disposable tenants.

Run from brain-memory with ``python -m research.qualify_desktop --allow-app ID``.
The caller must name permitted application IDs before sampling. Nothing captures
window contents, files or keystrokes; the application is not identified as a person.
This repository-only drill reuses the isolated integration fixture and cleans its
own tenant rows and temporary credentials. It never installs a background agent.
"""

import argparse
import json
import platform
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from pydantic import ConfigDict

from brain_memory.domain.desktop import DesktopConfig, DesktopQueueState
from brain_memory.domain.models import MemoryModel
from tests.activity_support import query
from tests.desktop_support import CONFIG, DesktopCustomer


class CommandResult(MemoryModel):
    """The real CLI result, without a relaxed or fixture response path."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)
    result: str | int
    queue: DesktopQueueState
    capability: str
    attention_or_business_success: bool
    filesystem_or_media_capture: bool


def invoke(customer: DesktopCustomer, root: Path, command: str) -> CommandResult:
    """Start a fresh real operator process; output failures without private paths."""
    result = subprocess.run(  # noqa: S603 -- fixed interpreter/module; explicit argv.
        [
            sys.executable,
            "-m",
            "brain_memory.interfaces.desktop_cli",
            command,
            "--directory",
            str(customer.directory),
            "--source-file",
            str(root / "desktop.json"),
            "--key-file",
            str(customer.directory / "producer.token"),
            "--outbox",
            str(root / "outbox"),
            "--namespace",
            "work",
        ],
        capture_output=True,
        timeout=30,
        check=False,
    )
    if result.returncode:
        raise RuntimeError("real desktop CLI qualification failed")
    return CommandResult.model_validate_json(result.stdout)


def qualify(root: Path, allowed_apps: tuple[str, ...]) -> dict[str, object]:
    """Exercise actual AppKit, CLI restart, durable receipt and current erasure."""
    config = DesktopConfig(
        identifier=CONFIG.identifier, enabled=True, allowed_apps=allowed_apps
    )
    (root / "desktop.json").write_text(config.model_dump_json())
    customer = DesktopCustomer(root / "customer")
    try:
        sampled = invoke(customer, root, "sample")
        if sampled.result != "queued" or sampled.queue.pending != 1:
            raise RuntimeError("no allowed foreground app; no successful drill claim")
        restarted = invoke(customer, root, "status")
        if restarted.queue != sampled.queue:
            raise RuntimeError("desktop queue did not survive process restart")
        delivered = invoke(customer, root, "flush")
        if delivered.result != 1 or delivered.queue.pending != 0:
            raise RuntimeError("desktop original was not durably acknowledged")
        customer.runtime = customer.restart()
        auditor = customer.runtime.activity(customer.runtime.access("auditor", "work"))
        page = auditor.page(query())
        if len(page.entries) != 1:
            raise RuntimeError("expected exactly one original in isolated namespace")
        original = page.entries[0]
        if (
            original.authority != "desktop_observation"
            or original.person_id is not None
            or original.payload.objects[0].identifier not in config.allowed_apps
        ):
            raise RuntimeError("desktop evidence or identity boundary mismatch")
        if auditor.read(original.identifier) != original:
            raise RuntimeError("reopened original does not match its timeline")
        if invoke(customer, root, "flush").result != 0:
            raise RuntimeError("empty retry generated a second original")
        operator = customer.runtime.activity(
            customer.runtime.access("operator", "work")
        )
        operator.erase(original.identifier)
        if auditor.read(original.identifier) is not None:
            raise RuntimeError("erased desktop observation remains readable")
        return {
            "status": "passed",
            "os": platform.platform(),
            "python": platform.python_version(),
            "probe": "real NSWorkspace.frontmostApplication",
            "allowed_app": original.payload.objects[0].identifier,
            "originals": 1,
            "cli_restart_and_receipts": True,
            "postgres_reopen": True,
            "live_erasure": True,
            "attention_or_business_success": False,
            "filesystem_or_media_capture": False,
            "synthetic_identity_and_isolated_tenants": True,
        }
    finally:
        customer.client.close()
        customer.cleanup()


def main() -> None:
    """Require explicit app consent and keep all installation state temporary."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--allow-app", action="append", required=True)
    args = parser.parse_args()
    with TemporaryDirectory(prefix="brain-memory-desktop-drill-") as directory:
        print(json.dumps(qualify(Path(directory), tuple(args.allow_app)), indent=2))


if __name__ == "__main__":
    main()
