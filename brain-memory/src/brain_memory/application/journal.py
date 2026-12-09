"""Durable capture → quoted extraction → projections через Fabric transport."""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING

from brain_fabric import BrainProvenance, new_event
from brain_fabric.domain.fault import FaultError, raise_fault

from brain_memory.domain.learning import Fact, Job

if TYPE_CHECKING:
    from brain_fabric.application.event_transport import EventTransport
    from brain_fabric.domain.context import BrainContext

    from brain_memory.application.learning_ports import (
        JournalSources,
        ProjectionStore,
        SemanticMemory,
    )
    from brain_memory.application.ports import Clock
    from brain_memory.application.service import MemoryService
    from brain_memory.domain.models import MemoryNamespace
    from brain_memory.domain.source_ledger import SourceEntry, SourceInput


def job_id(source_id: str, revision: int) -> str:
    """Стабильный ID в namespace; не включает случайный trace."""
    return "job-" + hashlib.sha256(f"{source_id}:{revision}".encode()).hexdigest()


class LearningJournal:
    """Идемпотентный consumer; LLM не получает ключи, права или транспорт."""

    def __init__(
        self,
        memory: MemoryService,
        ledger: JournalSources,
        projections: ProjectionStore,
        events: EventTransport,
        model: SemanticMemory | None,
        clock: Clock,
    ) -> None:
        """Связывает существующие seams и опциональную модель явно."""
        self._memory = memory
        self._ledger = ledger
        self._store = projections
        self._events = events
        self._model = model
        self._clock = clock

    def ingest(
        self,
        context: BrainContext,
        namespace: MemoryNamespace,
        identifier: str,
        payload: SourceInput,
    ) -> Job:
        """Сначала durable original; повтор восстанавливает разрыв до publish."""
        self._memory.authorize(context, namespace, "write")
        self._memory.authorize(context, namespace, "read")
        source = self._ledger.append(context, identifier, payload)
        identifier = job_id(identifier, payload.revision)
        old = self._store.get(identifier)
        if isinstance(old, Job) and old.state == "completed":
            return old
        job = (
            old
            if isinstance(old, Job)
            else Job(
                identifier=identifier,
                source=source.evidence,
                state="pending",
                updated_at=source.observed_at,
            )
        )
        if old is None:
            self._store.put(job)
        if job.state == "failed":
            job = job.model_copy(
                update={
                    "state": "pending",
                    "error": None,
                    "updated_at": self._clock.now(),
                }
            )
            self._store.put(job, replace=True)
        self._publish(context, namespace, source, job)
        return job

    def _publish(
        self,
        context: BrainContext,
        namespace: MemoryNamespace,
        source: SourceEntry,
        job: Job,
    ) -> None:
        identifier = job.identifier + f"-attempt-{job.attempts}"
        stable = (source.context or context).model_copy(
            update={
                "actor": source.actor,
                "operation_id": identifier,
                "trace_id": hashlib.sha256(identifier.encode()).hexdigest()[:32],
                "causation_id": None,
            }
        )
        event = new_event(
            context=stable,
            type="memory.source.accepted",
            version=1,
            subject_type="memory_source",
            subject_id=source.identifier,
            payload={
                "job_id": job.identifier,
                "source_id": source.identifier,
                "revision": source.payload.revision,
                "namespace_key": namespace.key,
            },
            provenance=BrainProvenance(
                source="brain-memory",
                producer="journal-v1",
                created_at=source.observed_at,
            ),
            occurred_at=source.payload.event_time,
            observed_at=source.observed_at,
        ).model_copy(update={"id": namespace.key + "-" + identifier})
        self._events.publish(namespace.scope, "memory-" + namespace.key, event)

    def process_once(
        self, context: BrainContext, namespace: MemoryNamespace
    ) -> Job | None:
        """Обрабатывает одну lease; commit результата раньше ack, рестарт безопасен."""
        self._memory.authorize(context, namespace, "write")
        self._memory.authorize(context, namespace, "read")
        delivery = self._events.receive(
            namespace.scope, "memory-" + namespace.key, "memory-projection-v1"
        )
        if delivery is None:
            return None
        identifier = delivery.event.payload.get("job_id")
        if (
            not isinstance(identifier, str)
            or delivery.event.payload.get("namespace_key") != namespace.key
        ):
            raise_fault("memory.invalid", "invalid memory event")
        old = self._store.get(identifier)
        if not isinstance(old, Job):
            self._events.acknowledge(namespace.scope, delivery)
            return None  # Удалённый источник не восстанавливается старой очередью.
        if old.state == "completed":
            self._events.acknowledge(namespace.scope, delivery)
            return old
        job = old.model_copy(
            update={
                "state": "running",
                "attempts": old.attempts + 1,
                "lease_token": delivery.token,
                "updated_at": self._clock.now(),
                "error": None,
            }
        )
        self._store.put(job, replace=True)
        try:
            completed = self._extract(context, namespace, job)
        except FaultError as exc:
            completed = job.model_copy(
                update={
                    "state": "failed",
                    "error": exc.fault.type,
                    "updated_at": self._clock.now(),
                }
            )
            # Удаление могло произойти во время вызова модели: не воскресить job.
            if self._store.get(job.identifier) is not None:
                self._store.put(completed, replace=True)
        self._events.acknowledge(namespace.scope, delivery)
        return completed

    def _extract(
        self, context: BrainContext, namespace: MemoryNamespace, job: Job
    ) -> Job:
        if self._model is None:
            raise_fault("memory.unavailable", "configure local_model in config.json")
        source = self._ledger.read(context, job.source.ref, int(job.source.revision))
        if source is None or source.evidence != job.source:
            raise_fault("memory.denied", "source unavailable")
        extraction, usage = self._model.extract(source.payload.text)
        if any(claim.quote not in source.payload.text for claim in extraction.claims):
            raise_fault("memory.invalid", "extraction quotation not found")
        now = self._clock.now()
        claims = {claim.model_dump_json(): claim for claim in extraction.claims}
        facts = tuple(
            Fact(
                identifier="fact-"
                + hashlib.sha256((job.identifier + key).encode()).hexdigest(),
                source=source.evidence,
                claim=claim,
                event_at=source.payload.event_time,
                observed_at=source.observed_at,
                projected_at=now,
                extractor=self._model.version
                + "@"
                + (usage.model_digest or "unverified"),
            )
            for key, claim in sorted(claims.items())
        )
        self._memory.authorize(context, namespace, "write")
        completed = job.model_copy(
            update={
                "state": "completed",
                "updated_at": now,
                "usage": usage,
                "fact_ids": tuple(f.identifier for f in facts),
            }
        )
        self._store.complete(completed, facts)
        return completed
