"""Explicit read-only source operator; no background installation or SaaS writes."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
from typing import TYPE_CHECKING

import psycopg
from brain_data.infrastructure.secret_store import FileSecretStore
from brain_fabric.domain.fault import FaultError

from brain_memory.application.connector_runner import ConnectorRunner
from brain_memory.domain.connectors import ConnectorError, GitHubSource
from brain_memory.infrastructure.connector_schema import install
from brain_memory.infrastructure.connector_store import PostgresConnectorProgress
from brain_memory.infrastructure.github_source import GitHubIssueSource
from brain_memory.interfaces.config import load_config
from brain_memory.interfaces.runtime import CustomerRuntime

if TYPE_CHECKING:
    from brain_memory.application.connector_ports import (
        ActivitySource,
        ConnectorProgress,
    )


def main() -> None:
    """Reuse private Memory installation, current credentials and operator config."""
    parser = argparse.ArgumentParser(prog="remnexa-connector")
    parser.add_argument("command", choices=("init", "status", "poll"))
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--source-file", type=Path, required=True)
    parser.add_argument("--key-file", type=Path, required=True)
    parser.add_argument("--namespace", required=True)
    args = parser.parse_args()
    try:
        _run(args)
    except ConnectorError as error:
        parser.exit(
            1, f"Connector operation failed: {error.code}. No cursor advanced.\n"
        )
    except OSError, ValueError, KeyError, FaultError, psycopg.Error:
        parser.exit(
            1, "Connector unavailable or unauthorized. Check private configuration.\n"
        )


def _run(args: argparse.Namespace) -> None:
    with args.source_file.open("rb") as stream:
        raw = stream.read(65537)
    if len(raw) > 65536:
        raise ValueError("source config limit")
    source_config = GitHubSource.model_validate_json(raw)
    secrets = FileSecretStore(args.directory / "secrets")
    runtime = CustomerRuntime(load_config(args.directory / "config.json"), secrets)
    bearer = args.key_file.read_text().strip()
    key = runtime.credentials.authenticate(bearer)
    access = runtime.access(
        key, args.namespace, credential_hash=hashlib.sha256(bearer.encode()).hexdigest()
    )
    source: ActivitySource = GitHubIssueSource(source_config, secrets)
    store = PostgresConnectorProgress(runtime.scoped, access.namespace)
    progress: ConnectorProgress = store
    runner = ConnectorRunner(
        source, progress, runtime.activity(access), source_config, runtime.clock
    )
    runner.authorize()
    if args.command == "init":
        install(runtime.scoped, access.namespace)
    state = runner.poll() if args.command == "poll" else store.read(source_config)
    runner.authorize()
    print(
        json.dumps(
            {
                "connector": source_config.identifier,
                "capabilities": source.capabilities().model_dump(mode="json"),
                "progress": state.model_dump(mode="json", exclude={"lease"}),
                "lease_active": state.lease is not None,
            }
        )
    )
    if state.error:
        raise ConnectorError(state.error)


if __name__ == "__main__":
    main()
