"""Проверяемый перенос полного namespace в пустое хранилище."""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING

from brain_fabric.domain.fault import raise_fault
from brain_fabric.domain.scope import TenantScope

from brain_memory.domain.learning import (
    Erasure,
    Fact,
    Job,
    Method,
    Outcome,
    Resolution,
    normalized,
)
from brain_memory.infrastructure.projection_store import PostgresProjectionStore

if TYPE_CHECKING:
    from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

    from brain_memory.domain.learning import Artifact
    from brain_memory.domain.models import MemoryNamespace
    from brain_memory.domain.source_ledger import NamespaceExport


def validate_archive(archive: NamespaceExport, namespace: MemoryNamespace) -> None:
    """Отклоняет чужой scope, хеши, цитаты и отсутствующие основания до записи."""
    if archive.format != "remnexa-export-v1" or archive.memory.namespace != namespace:
        raise_fault("memory.invalid", "archive identity differs")
    sources = {(s.identifier, str(s.payload.revision)): s for s in archive.sources}
    if len(sources) != len(archive.sources):
        raise_fault("memory.invalid", "duplicate source revision")
    erased = {a.source_id for a in archive.artifacts if isinstance(a, Erasure)}
    for source in archive.sources:
        if (
            source.context is not None
            and TenantScope.from_context(source.context) != namespace.scope
        ):
            raise_fault("memory.invalid", "source scope differs")
        if (
            source.identifier in erased
            or hashlib.sha256(source.payload.text.encode()).hexdigest() != source.sha256
        ):
            raise_fault("memory.invalid", "invalid original hash or erased source")
    _validate_links(archive)
    for artifact in archive.artifacts:
        if isinstance(artifact, Erasure):
            continue
        entry = sources.get((artifact.source.ref, artifact.source.revision))
        if entry is None or entry.evidence != artifact.source:
            raise_fault("memory.invalid", "missing archive evidence")
        if (
            isinstance(artifact, Fact)
            and artifact.claim.quote not in entry.payload.text
        ):
            raise_fault("memory.invalid", "invalid archive quotation")


def _validate_links(archive: NamespaceExport) -> None:
    """Проверяет замыкание ссылок, цитаты исходов и граф версий до импорта."""
    artifacts = {a.identifier: a for a in archive.artifacts}
    if len(artifacts) != len(archive.artifacts):
        raise_fault("memory.invalid", "duplicate projection identity")
    originals = {(s.identifier, str(s.payload.revision)): s for s in archive.sources}
    for item in archive.artifacts:
        _validate_projection_links(item, artifacts)
        if isinstance(item, Outcome):
            entry = originals.get((item.source.ref, item.source.revision))
            if entry is None or item.quote not in entry.payload.text:
                raise_fault("memory.invalid", "invalid outcome quotation")
    _validate_curated(archive)


def _validate_curated(archive: NamespaceExport) -> None:
    """Проверяет основания и контексты совместимого рабочего снимка."""
    originals = {(s.identifier, str(s.payload.revision)): s for s in archive.sources}
    state = archive.memory
    if state.generation == 0 and (state.records or state.receipts or state.forgotten):
        raise_fault("memory.invalid", "nonempty initial snapshot")
    ids = {r.draft.id for r in state.records}
    for record in state.records:
        if not {*record.draft.supporting_ids, *record.draft.supersedes} <= ids:
            raise_fault("memory.invalid", "missing curated reference")
        for ref in record.draft.sources:
            original = originals.get((ref.ref, ref.revision))
            if original is None or original.evidence != ref:
                raise_fault("memory.invalid", "missing curated evidence")
    for receipt in state.receipts:
        if TenantScope.from_context(receipt.context) != state.namespace.scope:
            raise_fault("memory.invalid", "receipt scope differs")


def _validate_projection_links(item: Artifact, items: dict[str, Artifact]) -> None:
    """Отклоняет ссылки на отсутствующие или несовместимые объекты."""
    if isinstance(item, Job):
        for identifier in item.fact_ids:
            fact = items.get(identifier)
            if not isinstance(fact, Fact) or fact.source != item.source:
                raise_fault("memory.invalid", "missing job fact")
    if isinstance(item, Method):
        visited = {item.identifier}
        previous = item.previous
        while previous is not None:
            parent = items.get(previous)
            if previous in visited or not isinstance(parent, Method):
                raise_fault("memory.invalid", "invalid method ancestry")
            visited.add(previous)
            previous = parent.previous
    if isinstance(item, Outcome) and not isinstance(items.get(item.method_id), Method):
        raise_fault("memory.invalid", "missing outcome method")
    if isinstance(item, Resolution):
        _validate_resolution(item, items)


def _validate_resolution(item: Resolution, items: dict[str, Artifact]) -> None:
    """Проверяет, что разрешён спор одного предмета и предиката."""
    selected = items.get(item.selected)
    if not isinstance(selected, Fact) or item.selected in item.rejected:
        raise_fault("memory.invalid", "invalid selected fact")
    key = (normalized(selected.claim.subject), normalized(selected.claim.predicate))
    for identifier in item.rejected:
        other = items.get(identifier)
        if not isinstance(other, Fact) or key != (
            normalized(other.claim.subject),
            normalized(other.claim.predicate),
        ):
            raise_fault("memory.invalid", "invalid competing fact")


def restore_archive(
    scoped: ScopedPostgres, namespace: MemoryNamespace, archive: NamespaceExport
) -> None:
    """Атомарно импортирует только в пустой namespace с той же идентичностью."""
    validate_archive(archive, namespace)
    store = PostgresProjectionStore(scoped, namespace)
    with scoped.connection(namespace.scope) as conn:
        store.lock(conn)
        present = conn.execute(
            "SELECT EXISTS(SELECT 1 FROM remnexa_sources_v1 "
            "WHERE tenant_id=%s AND namespace_key=%s) "
            "OR EXISTS(SELECT 1 FROM brain_memory_state_v1 "
            "WHERE tenant_id=%s AND namespace_key=%s) "
            "OR EXISTS(SELECT 1 FROM "
            "brain_memory_projection_v1 WHERE tenant_id=%s AND namespace_key=%s)",
            (*store.key, *store.key, *store.key),
        ).fetchone()
        if present is None or present[0]:
            raise_fault("memory.conflict", "restore target must be empty")
        for source in archive.sources:
            conn.execute(
                "INSERT INTO remnexa_sources_v1 VALUES(%s,%s,%s,%s,%s::jsonb)",
                (
                    *store.key,
                    source.identifier,
                    source.payload.revision,
                    source.model_dump_json(),
                ),
            )
        for artifact in archive.artifacts:
            if isinstance(artifact, Job) and artifact.state in {"running", "pending"}:
                artifact = artifact.model_copy(
                    update={"state": "failed", "error": "restore_requires_requeue"}
                )
            store.write(conn, artifact)
        if archive.memory.generation > 0:
            conn.execute(
                "INSERT INTO brain_memory_state_v1 VALUES(%s,%s,%s,%s::jsonb)",
                (
                    *store.key,
                    archive.memory.generation,
                    archive.memory.model_dump_json(),
                ),
            )
