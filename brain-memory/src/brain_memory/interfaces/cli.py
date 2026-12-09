"""Операторские команды Remnexa: установка, ключи и запуск одного worker."""

import argparse
import hashlib
import ipaddress
import logging
import os
import secrets
from pathlib import Path

import psycopg
from brain_data.infrastructure.secret_store import FileSecretStore
from brain_fabric.domain.fault import FaultError
from brain_fabric.domain.scope import TenantScope

from brain_memory.domain.models import MemoryNamespace
from brain_memory.interfaces.config import KeyGrant, ServerConfig, load_config
from brain_memory.interfaces.runtime import CustomerRuntime


def private_file(path: Path, content: str) -> None:
    """Создаёт приватный файл без перезаписи существующего файла или ссылки."""
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
        stream.write(content)
        stream.flush()
        os.fsync(stream.fileno())


def issue_key(
    directory: Path, key_id: str, output: Path, *, rotate: bool = False
) -> None:
    """Создаёт 256-bit ключ; digest на сервере, исходник только в private output."""
    config = load_config(directory / "config.json")
    key = config.keys[key_id]
    target = directory / "secrets" / key.credential_ref
    if target.exists() and not rotate:
        raise FileExistsError("credential exists; use rotate explicitly")
    bearer = f"{key_id}.{secrets.token_urlsafe(32)}"
    private_file(output, bearer + "\n")
    digest = hashlib.sha256(bearer.encode()).hexdigest()
    temporary = target.with_name(target.name + "." + secrets.token_hex(8))
    private_file(temporary, digest + "\n")
    os.replace(temporary, target)


def initialize(directory: Path, tenant: str, database_file: Path) -> None:
    """Создаёт отдельную установку; существующая директория не изменяется."""
    dsn = database_file.read_text(encoding="utf-8").strip()
    if not dsn:
        raise ValueError("database secret file is empty")
    config = ServerConfig(
        namespaces={
            "default": MemoryNamespace(
                scope=TenantScope(tenant_id=tenant),
                owner="customer",
                workspace="default",
            )
        },
        keys={
            "owner": KeyGrant(
                credential_ref="owner-hash",
                can_export=True,
                grants={"default": ("read", "write", "forget")},
            )
        },
    )
    directory.mkdir(mode=0o700)
    (directory / "secrets").mkdir(mode=0o700)
    private_file(directory / "config.json", config.model_dump_json(indent=2) + "\n")
    private_file(directory / "secrets" / config.database_ref, dsn + "\n")
    issue_key(directory, "owner", directory / "owner.token")


def bind_host(
    host: str, *, public: bool, config: ServerConfig, secrets_dir: Path
) -> str:
    """Loopback by default; any other address only with --public and real keys."""
    try:
        loopback = host == "localhost" or ipaddress.ip_address(host).is_loopback
    except ValueError:
        loopback = False
    if loopback:
        return host
    if not public:
        raise ValueError("non-loopback bind requires --public")
    if not config.keys or any(
        not (secrets_dir / key.credential_ref).is_file() for key in config.keys.values()
    ):
        raise ValueError("public bind requires an issued credential for every key")
    return host


def main() -> None:
    """Запускает только явную операторскую команду; секреты не выводятся."""
    parser = argparse.ArgumentParser(prog="remnexa")
    parser.add_argument(
        "command",
        choices=(
            "init",
            "init-db",
            "init-transport",
            "issue-key",
            "rotate-key",
            "revoke-key",
            "serve",
            "worker",
            "activity-worker",
            "export",
            "import",
            "eval-paired",
        ),
    )
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--tenant", default="customer")
    parser.add_argument("--database-file", type=Path)
    parser.add_argument("--key-id", default="owner")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--port", type=int, default=8811)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument(
        "--public", action="store_true", help="allow a non-loopback bind"
    )
    parser.add_argument("--input", type=Path)
    parser.add_argument("--key-file", type=Path)
    parser.add_argument("--namespace", default="default")
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--model", help="eval-paired: installed local model name")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    try:
        _execute(args)
    except OSError, ValueError, KeyError, FaultError, psycopg.Error:
        parser.exit(
            1,
            "Operation failed. Check configuration, file "
            "permissions and command arguments. No existing installation was reset.\n",
        )


def _execute(args: argparse.Namespace) -> None:
    if args.command == "init":
        if args.database_file is None:
            raise ValueError("--database-file required")
        initialize(args.directory, args.tenant, args.database_file)
        return
    if args.command in {"worker", "activity-worker", "export", "import"}:
        from brain_memory.interfaces.operator import operate

        operate(args)
        return
    if args.command == "eval-paired":
        from brain_memory.evaluation.paired import command

        command(args)
        return
    config = load_config(args.directory / "config.json")
    if args.command == "init-transport":
        _install_transport(args, config)
        return
    if args.command in {"issue-key", "rotate-key"}:
        if args.output is None:
            raise ValueError("--output required")
        issue_key(
            args.directory,
            args.key_id,
            args.output,
            rotate=args.command == "rotate-key",
        )
        return
    if args.command == "revoke-key":
        reference = config.keys[args.key_id].credential_ref
        (args.directory / "secrets" / reference).unlink(missing_ok=True)
        return
    runtime = CustomerRuntime(config, FileSecretStore(args.directory / "secrets"))
    if args.command == "init-db":
        runtime.initialize()
        return
    host = bind_host(
        args.host,
        public=args.public,
        config=config,
        secrets_dir=args.directory / "secrets",
    )
    import uvicorn

    from brain_memory.interfaces.http import create_app

    uvicorn.run(
        create_app(runtime),
        host=host,
        port=args.port,
        workers=1,
        access_log=False,
        proxy_headers=False,
        limit_concurrency=config.concurrency + 4,
        timeout_keep_alive=5,
    )


def _install_transport(args: argparse.Namespace, config: ServerConfig) -> None:
    """Вызывает существующую административную миграцию Fabric отдельно."""
    if args.database_file is None:
        raise ValueError("--database-file requires an admin connection file")
    from brain_fabric.infrastructure.event_transport_schema import (
        install_event_transport,
    )

    secrets = FileSecretStore(args.directory / "secrets")
    with psycopg.connect(secrets.get(config.database_ref)) as app_conn:
        row = app_conn.execute("SELECT current_user").fetchone()
    if row is None:
        raise ValueError("runtime role unavailable")
    with psycopg.connect(args.database_file.read_text().strip()) as conn:
        install_event_transport(
            conn, schema=config.transport_schema, app_role=str(row[0])
        )


if __name__ == "__main__":
    main()
