"""Операторский worker и перенос архивов; не скрывает незавершённую обработку."""

from __future__ import annotations

import hashlib
import logging
import time
from typing import TYPE_CHECKING

from brain_data.infrastructure.secret_store import FileSecretStore
from brain_fabric.domain.fault import FaultError

from brain_memory.application.journal import job_id
from brain_memory.domain.learning import Job
from brain_memory.domain.source_ledger import NamespaceExport
from brain_memory.infrastructure.archive import restore_archive
from brain_memory.interfaces.config import load_config
from brain_memory.interfaces.runtime import Access, CustomerRuntime

if TYPE_CHECKING:
    import argparse

LOG = logging.getLogger("remnexa.worker")


def operate(args: argparse.Namespace) -> None:
    """Worker проверяет актуальный ключ перед каждым заданием, включая отзыв."""
    from brain_memory.interfaces.cli import private_file

    directory = args.directory
    config = load_config(directory / "config.json")
    runtime = CustomerRuntime(config, FileSecretStore(directory / "secrets"))
    token_file = args.key_file or directory / "owner.token"
    bearer = token_file.read_text().strip()
    key = runtime.credentials.authenticate(bearer)
    access = runtime.access(
        key, args.namespace, credential_hash=hashlib.sha256(bearer.encode()).hexdigest()
    )
    if args.command == "activity-worker":
        _activity_worker(args, runtime)
        return
    if args.command == "export":
        runtime.require_legacy_archive(access)
        if not access.can_export or args.output is None:
            raise ValueError("export requires archive grant and --output")
        private_file(
            args.output, access.ledger.export(access.context).model_dump_json() + "\n"
        )
        return
    if args.command == "import":
        runtime.require_legacy_archive(access)
        _restore(args, runtime, access)
        return
    _reconcile(runtime, access)
    while True:
        key = runtime.credentials.authenticate(token_file.read_text().strip())
        access = runtime.access(key, args.namespace)
        try:
            result = runtime.journal(access).process_once(
                access.context, access.namespace
            )
            if isinstance(result, Job):
                LOG.info(
                    "job=%s state=%s attempts=%s",
                    result.identifier,
                    result.state,
                    result.attempts,
                )
        except FaultError as exc:
            LOG.error("worker fault=%s", exc.fault.type)
            if args.once:
                raise
        if args.once:
            return
        time.sleep(0.5)


def _restore(
    args: argparse.Namespace, runtime: CustomerRuntime, access: Access
) -> None:
    """Проверяет private archive и передаёт атомарному restore адаптеру."""
    if not access.can_export or args.input is None:
        raise ValueError("import requires archive grant and --input")
    access.memory.authorize(access.context, access.namespace, "write")
    with args.input.open("rb") as stream:
        content = stream.read(268435457)
    if len(content) > 268435456:
        raise ValueError("operator import limited to 256 MiB per archive")
    restore_archive(
        runtime.scoped,
        access.namespace,
        NamespaceExport.model_validate_json(content),
    )


def _reconcile(runtime: CustomerRuntime, access: Access) -> None:
    """Восстанавливает публикацию сохранённых оригиналов, не повторяя failed jobs."""
    after_id, after_revision = "", 0
    while True:
        page = access.ledger.page(access.context, after_id, after_revision)
        if not page:
            return
        for source in page:
            job = runtime.projections(access).get(
                job_id(source.identifier, source.payload.revision)
            )
            if job is None or (
                isinstance(job, Job) and job.state in {"pending", "running"}
            ):
                runtime.journal(access).ingest(
                    access.context, access.namespace, source.identifier, source.payload
                )
        after_id, after_revision = page[-1].identifier, page[-1].payload.revision


def _activity_worker(args: argparse.Namespace, runtime: CustomerRuntime) -> None:
    """Обрабатывает persisted intents без участия semantic модели."""
    token_file = args.key_file or args.directory / "owner.token"
    while True:
        bearer = token_file.read_text().strip()
        key = runtime.credentials.authenticate(bearer)
        access = runtime.access(
            key,
            args.namespace,
            credential_hash=hashlib.sha256(bearer.encode()).hexdigest(),
        )
        worker = runtime.activity_worker(access)
        published = worker.publish_pending()
        identifier = worker.process_once()
        LOG.info(
            "activity published=%s processed=%s", published, identifier is not None
        )
        if args.once:
            return
        time.sleep(0.5)
