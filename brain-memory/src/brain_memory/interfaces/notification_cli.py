"""Explicit signed delivery import through the existing private Memory installation."""

from __future__ import annotations

import argparse
import hashlib
from pathlib import Path

import psycopg
from brain_data.infrastructure.secret_store import FileSecretStore
from brain_fabric.domain.fault import FaultError

from brain_memory.application.connector_runner import ConnectorRunner
from brain_memory.application.notifications import (
    MAX_BODY,
    ConnectorNotifications,
    NotificationInbox,
)
from brain_memory.domain.connectors import ConnectorError, GitHubSource
from brain_memory.domain.notifications import DeliveryHeaders, WebhookConfig
from brain_memory.infrastructure.connector_store import PostgresConnectorProgress
from brain_memory.infrastructure.github_source import GitHubIssueSource
from brain_memory.infrastructure.notification_schema import install
from brain_memory.infrastructure.notification_store import PostgresNotificationInbox
from brain_memory.interfaces.config import load_config
from brain_memory.interfaces.runtime import CustomerRuntime


def _read(path: Path, limit: int) -> bytes:
    with path.open("rb") as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise ConnectorError("invalid_source")
    return raw


def main() -> None:
    """No HTTP endpoint; a trusted gateway/operator preserves raw bytes and headers."""
    parser = argparse.ArgumentParser(prog="remnexa-notification")
    parser.add_argument("command", choices=("init", "receive", "status"))
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--source-file", type=Path, required=True)
    parser.add_argument("--webhook-file", type=Path, required=True)
    parser.add_argument("--key-file", type=Path, required=True)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--body-file", type=Path)
    parser.add_argument("--headers-file", type=Path)
    args = parser.parse_args()
    if args.command == "receive" and (
        args.body_file is None or args.headers_file is None
    ):
        parser.error("receive requires --body-file and --headers-file")
    try:
        _run(args)
    except ConnectorError as error:
        parser.exit(1, f"Notification failed: {error.code}. No activity created.\n")
    except OSError, ValueError, KeyError, FaultError, psycopg.Error:
        parser.exit(
            1, "Notification unavailable or unauthorized; check private setup.\n"
        )


def _run(args: argparse.Namespace) -> None:
    source = GitHubSource.model_validate_json(_read(args.source_file, 65536))
    config = WebhookConfig.model_validate_json(_read(args.webhook_file, 4096))
    secrets = FileSecretStore(args.directory / "secrets")
    runtime = CustomerRuntime(load_config(args.directory / "config.json"), secrets)
    bearer = _read(args.key_file, 4096).decode().strip()
    key = runtime.credentials.authenticate(bearer)
    access = runtime.access(
        key, args.namespace, credential_hash=hashlib.sha256(bearer.encode()).hexdigest()
    )
    runner = ConnectorRunner(
        GitHubIssueSource(source, secrets),
        PostgresConnectorProgress(runtime.scoped, access.namespace),
        runtime.activity(access),
        source,
        runtime.clock,
    )
    runner.authorize()
    if args.command == "init":
        install(runtime.scoped, access.namespace)
    inbox: NotificationInbox = PostgresNotificationInbox(
        runtime.scoped, access.namespace
    )
    service = ConnectorNotifications(runner, inbox, config, secrets)
    if args.command == "receive":
        headers = DeliveryHeaders.model_validate_json(_read(args.headers_file, 4096))
        result = service.receive(_read(args.body_file, MAX_BODY), headers)
        print(result.model_dump_json())
    else:
        print(service.status().model_dump_json())


if __name__ == "__main__":
    main()
