"""Операторский запуск локального reference host и явного CLI producer."""

from __future__ import annotations

import argparse
import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from brain_fabric.domain.scope import TenantScope

from brain_memory.domain.activity import (
    ActivityBatch,
    ActivityBinding,
    ActivityData,
    ActivityInput,
    ActivityVisibility,
    ObjectRef,
    ProducerPolicy,
)
from brain_memory.domain.capture_host import HostConfig, HostMember
from brain_memory.domain.content import ContentBinding
from brain_memory.domain.models import MemoryNamespace
from brain_memory.interfaces.capture_host_runtime import CaptureHostRuntime
from brain_memory.interfaces.cli import issue_key, private_file
from brain_memory.interfaces.config import KeyGrant, ServerConfig


def initialize_host(
    directory: Path, database_file: Path, port: int
) -> CaptureHostRuntime:
    """Создаёт новую private установку, не меняя текущий сервер/конфигурацию."""
    if not 1024 <= port <= 65535:
        raise ValueError("port outside local range")
    namespace = MemoryNamespace(
        scope=TenantScope(tenant_id="remnexa-host-" + uuid4().hex),
        owner="demo-project",
        workspace="northstar",
    )
    backend = ProducerPolicy(
        identifier="host-backend",
        origin="backend",
        version="host-v1",
        event_types=("business.record_updated",),
        fields=("label", "field", "before", "after"),
    )
    browser = ProducerPolicy(
        identifier="host-browser",
        origin="browser",
        version="host-v1",
        trusted_host_session=True,
        event_types=(
            "ui.page_viewed",
            "ui.element_activated",
            "ui.form_submitted",
            "ui.field_changed",
        ),
        fields=("label", "route", "field", "before", "after"),
    )
    terminal = ProducerPolicy(
        identifier="host-cli",
        origin="cli",
        version="host-v1",
        event_types=("cli.command_finished",),
        fields=("label", "exit_code"),
    )
    keys = {
        "backend": KeyGrant(
            credential_ref="backend-hash",
            grants={"project": ("activity_ingest",)},
            activity={"project": ActivityBinding(producer=backend)},
        ),
        "browser": KeyGrant(
            credential_ref="browser-hash",
            grants={"project": ("activity_ingest",)},
            activity={"project": ActivityBinding(producer=browser)},
        ),
        "terminal": KeyGrant(
            credential_ref="terminal-hash",
            grants={"project": ("activity_ingest",)},
            activity={"project": ActivityBinding(producer=terminal)},
        ),
        "operator": KeyGrant(
            credential_ref="operator-hash",
            content={"project": ContentBinding(all_objects=True)},
            grants={
                "project": (
                    "activity_read",
                    "activity_identity",
                    "activity_process",
                    "activity_audit",
                    "activity_erase",
                    "content_read",
                    "content_process",
                )
            },
            activity={
                "project": ActivityBinding(
                    visibility=ActivityVisibility(all_objects=True, all_persons=True)
                )
            },
        ),
    }
    extension = ProducerPolicy.model_validate(
        {**browser.model_dump(), "identifier": "host-extension", "version": "mv3-v1"}
    )
    keys["extension"] = KeyGrant(
        credential_ref="extension-hash",
        grants={"project": ("activity_ingest",)},
        activity={"project": ActivityBinding(producer=extension)},
    )
    members = {}
    for identifier, name in (("alice", "Alice Morgan"), ("bob", "Bob Chen")):
        keys[identifier] = KeyGrant(
            credential_ref=identifier + "-hash",
            grants={"project": ("activity_read", "content_ingest", "content_read")},
            content={
                "project": ContentBinding(
                    producer="notes-" + identifier,
                    objects=(
                        ObjectRef(
                            kind="conversation", identifier="notes-" + identifier
                        ),
                    ),
                )
            },
            activity={
                "project": ActivityBinding(
                    visibility=ActivityVisibility(
                        person_ids=(identifier,), all_objects=True
                    )
                )
            },
        )
        members[identifier] = HostMember(
            display=name,
            account_id=identifier,
            person_id=identifier,
            reader_key=identifier,
        )
    config = ServerConfig(
        namespaces={"project": namespace}, keys=keys, requests_per_minute=1000
    )
    host = HostConfig(
        namespace="project",
        backend_key="backend",
        browser_key="browser",
        extension_key="extension",
        operator_key="operator",
        origin=f"http://127.0.0.1:{port}",
        demo_identity_switch=True,
        members=members,
    )
    directory.mkdir(mode=0o700)
    (directory / "secrets").mkdir(mode=0o700)
    private_file(directory / "config.json", config.model_dump_json(indent=2) + "\n")
    private_file(directory / "host.json", host.model_dump_json(indent=2) + "\n")
    private_file(
        directory / "secrets/database", database_file.read_text().strip() + "\n"
    )
    for key in keys:
        issue_key(directory, key, directory / (key + ".token"))
    runtime = CaptureHostRuntime(directory)
    runtime.initialize()
    return runtime


def main() -> None:
    """Запускает только явную команду; сырые ключи и аргументы shell не печатает."""
    parser = argparse.ArgumentParser(prog="remnexa-host")
    parser.add_argument("command", choices=("init", "serve", "relay", "record-cli"))
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--database-file", type=Path)
    parser.add_argument(
        "--frontend",
        type=Path,
        default=Path(__file__).resolve().parents[3] / "web/dist",
    )
    parser.add_argument("--port", type=int, default=8822)
    parser.add_argument("--exit-code", type=int, default=0)
    parser.add_argument("--object", default="quality-check")
    parser.add_argument("--receipt-file", type=Path)
    args = parser.parse_args()
    if args.command == "init":
        if args.database_file is None:
            parser.error("--database-file required for init")
        initialize_host(args.directory, args.database_file, args.port)
        print(
            "Private reference installation initialized. No production identity "
            "or cloud resources created."
        )
        return
    runtime = CaptureHostRuntime(args.directory)
    if args.command == "relay":
        print(json.dumps(runtime.process()))
        return
    if args.command == "record-cli":
        _record_cli(runtime, args)
        return
    import uvicorn

    from brain_memory.interfaces.capture_host_http import create_capture_host

    port = int(runtime.config.origin.rsplit(":", 1)[1])
    uvicorn.run(
        create_capture_host(runtime, args.frontend),
        host="127.0.0.1",
        port=port,
        access_log=False,
        proxy_headers=False,
    )


def _record_cli(runtime: CaptureHostRuntime, args: argparse.Namespace) -> None:
    """Записывает явно переданный результат; не выполняет и не перехватывает shell."""
    if args.receipt_file is None:
        raise ValueError("--receipt-file required; keep the same file for retries")
    path = args.receipt_file
    if path.exists():
        payload = ActivityInput.model_validate_json(path.read_bytes())
    else:
        identifier = uuid4().hex
        payload = ActivityInput(
            event_id=identifier,
            event_type="cli.command_finished",
            occurred_at=datetime.now(UTC),
            stream_id="explicit-" + identifier,
            sequence=1,
            objects=(ObjectRef(kind="task", identifier=args.object),),
            data=ActivityData(
                label="Explicit command result", exit_code=args.exit_code
            ),
        )
        private_file(path, payload.model_dump_json() + "\n")
    receipt = runtime.memory("terminal").ingest(ActivityBatch(events=(payload,)))[0]
    print(
        json.dumps(
            {
                "status": receipt.status,
                "identifier": receipt.identifier,
                "error": receipt.error,
                "input_sha256": hashlib.sha256(
                    payload.model_dump_json().encode()
                ).hexdigest(),
            }
        )
    )


if __name__ == "__main__":
    main()
