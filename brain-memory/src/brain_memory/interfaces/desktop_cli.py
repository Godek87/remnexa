"""Explicit desktop operator; no autostart, hidden capture or public OS API."""

from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
from pathlib import Path
from typing import TYPE_CHECKING

import psycopg
from brain_data.infrastructure.secret_store import FileSecretStore
from brain_fabric.domain.fault import FaultError

from brain_memory.application.desktop import DesktopCapture
from brain_memory.domain.desktop import DesktopConfig, DesktopError
from brain_memory.infrastructure.desktop_outbox import SQLiteDesktopOutbox
from brain_memory.infrastructure.macos_foreground import MacOSForeground
from brain_memory.interfaces.config import load_config
from brain_memory.interfaces.runtime import CustomerRuntime

if TYPE_CHECKING:
    from brain_memory.application.desktop_ports import DesktopOutbox, ForegroundSource


def main() -> None:
    """Run one explicit bounded desktop operation using existing Memory credentials."""
    parser = argparse.ArgumentParser(prog="remnexa-desktop")
    parser.add_argument("command", choices=("sample", "flush", "status", "purge"))
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--source-file", type=Path, required=True)
    parser.add_argument("--key-file", type=Path, required=True)
    parser.add_argument("--outbox", type=Path, required=True)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--confirm-drop", action="store_true")
    args = parser.parse_args()
    try:
        _run(args)
    except DesktopError as error:
        parser.exit(1, f"Desktop operation failed: {error.code}.\n")
    except OSError, ValueError, KeyError, FaultError, psycopg.Error, sqlite3.Error:
        parser.exit(
            1, "Desktop unavailable or unauthorized; inspect private configuration.\n"
        )


def _run(args: argparse.Namespace) -> None:
    with args.source_file.open("rb") as stream:
        raw = stream.read(65537)
    if len(raw) > 65536:
        raise ValueError("source configuration limit")
    config = DesktopConfig.model_validate_json(raw)
    if not config.enabled:
        raise DesktopError("disabled")
    runtime = CustomerRuntime(
        load_config(args.directory / "config.json"),
        FileSecretStore(args.directory / "secrets"),
    )
    with args.key_file.open() as stream:
        bearer = stream.read(4097).strip()
    if len(bearer) > 4096:
        raise ValueError("invalid credential file")
    epoch = hashlib.sha256(bearer.encode()).hexdigest()
    key = runtime.credentials.authenticate(bearer)
    access = runtime.access(key, args.namespace, credential_hash=epoch)
    memory = runtime.activity(access)
    memory.authorize("activity_ingest")
    policy = memory.binding.producer
    if policy is None:
        raise DesktopError("invalid_policy")
    binding = hashlib.sha256(
        json.dumps(
            [
                access.namespace.key,
                access.context.actor,
                epoch,
                config.model_dump_json(),
                policy.model_dump_json(),
            ],
            separators=(",", ":"),
        ).encode()
    ).hexdigest()
    outbox: DesktopOutbox = SQLiteDesktopOutbox(
        args.outbox, binding, policy.first_sequence
    )
    source: ForegroundSource = MacOSForeground()
    capture = DesktopCapture(config, source, outbox, memory, runtime.clock)
    capture.authorize()
    result: str | int = "status"
    if args.command == "sample":
        result = capture.sample()
    elif args.command == "flush":
        result = capture.flush()
    elif args.command == "purge":
        if not args.confirm_drop:
            raise ValueError("purge requires explicit confirmation")
        result = outbox.purge()
    print(
        json.dumps(
            {
                "result": result,
                "queue": outbox.status().model_dump(),
                "capability": "macos-foreground-observation",
                "attention_or_business_success": False,
                "filesystem_or_media_capture": False,
            }
        )
    )


if __name__ == "__main__":
    main()
