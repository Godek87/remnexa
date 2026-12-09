"""Explicit privileged Activity-object quarantine, purge and recovery commands."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

import psycopg
from brain_data.infrastructure.secret_store import FileSecretStore
from brain_fabric.domain.fault import FaultError

from brain_memory.application.object_control import (
    ActivityObjectControl,
    ObjectControlStore,
)
from brain_memory.domain.object_control import ObjectCommand, ObjectTarget
from brain_memory.infrastructure.activity_schema import install
from brain_memory.infrastructure.object_control_store import PostgresObjectControl
from brain_memory.interfaces.config import load_config
from brain_memory.interfaces.runtime import CustomerRuntime


def _read(path: Path, limit: int) -> bytes:
    with path.open("rb") as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise ValueError("object control input limit")
    return raw


def main() -> None:
    """Authenticate existing operator; erase confirmation is distinct from ingest."""
    parser = argparse.ArgumentParser(prog="remnexa-object-control")
    parser.add_argument("command", choices=("init", "status", "apply", "rebuild"))
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--key-file", type=Path, required=True)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--input-file", type=Path)
    parser.add_argument("--confirm-erase", action="store_true")
    args = parser.parse_args()
    if args.command != "init" and args.input_file is None:
        parser.error("status/apply/rebuild require --input-file")
    try:
        _run(args)
    except FaultError as error:
        parser.exit(1, f"Object control failed: {error.fault.type}.\n")
    except OSError, ValueError, KeyError, psycopg.Error:
        parser.exit(1, "Object control unavailable or invalid; check private setup.\n")


def _run(args: argparse.Namespace) -> None:
    secrets = FileSecretStore(args.directory / "secrets")
    runtime = CustomerRuntime(load_config(args.directory / "config.json"), secrets)
    bearer = _read(args.key_file, 4096).decode().strip()
    key = runtime.credentials.authenticate(bearer)
    digest = hashlib.sha256(bearer.encode()).hexdigest()
    access = runtime.access(key, args.namespace, credential_hash=digest)
    if args.command == "init":
        # v1 runtime.activity() intentionally fails readiness until migration.
        # Reuse the canonical permission decision before explicit installation.
        permission = f"memory.activity_erase:{access.namespace.key}"
        decision = runtime.permissions.check(access.context, permission)
        if (
            decision.kind != "allow"
            or decision.principal_id != access.context.actor
            or decision.permission != permission
        ):
            raise ValueError("migration requires operator erase authority")
        runtime.credentials.check_snapshot(key, digest)
        install(runtime.scoped, access.namespace)
        runtime.credentials.check_snapshot(key, digest)
        print('{"activity_schema_version":2,"status":"initialized"}')
        return
    memory = runtime.activity(access)
    store: ObjectControlStore = PostgresObjectControl(runtime.scoped, access.namespace)
    service = ActivityObjectControl(memory, store, runtime.clock)
    raw = _read(args.input_file, 8192)
    if args.command == "apply":
        command = ObjectCommand.model_validate_json(raw)
        if command.action == "erase" and not args.confirm_erase:
            raise ValueError("erase requires --confirm-erase")
        print(service.apply(command).model_dump_json())
    elif args.command == "rebuild":
        target = ObjectTarget.model_validate_json(raw)
        print(json.dumps({"rebuilt": service.rebuild(target), "limit": 100}))
    else:
        state = service.status(ObjectTarget.model_validate_json(raw))
        print(state.model_dump_json() if state else "null")


if __name__ == "__main__":
    main()
