"""CDC-оркестратор: snapshot → durable batch → EventTransport (CH-048)."""

import hashlib
import json
from typing import TYPE_CHECKING, Protocol

from brain_fabric.application.propagation import new_event
from brain_fabric.domain.fault import FaultError, new_fault, raise_fault
from brain_fabric.domain.provenance import BrainProvenance
from pydantic import ValidationError

from brain_data.domain.cdc import CdcBatch, CdcSnapshot, CdcTable
from brain_data.domain.epoch import EnterpriseEpoch, EpochPosition
from brain_data.domain.projection import DataDelta

if TYPE_CHECKING:
    from contextlib import AbstractContextManager

    from brain_fabric.application.event_transport import EventTransport
    from brain_fabric.application.registry import EventTypeRegistry
    from brain_fabric.domain.context import BrainContext
    from brain_fabric.domain.event import BrainEvent
    from brain_fabric.domain.scope import TenantScope

    from brain_data.application.registry import SourceRegistry
    from brain_data.application.secrets import SecretStore
    from brain_data.domain.source import SourceManifest


class SnapshotReader(Protocol):
    """Порт чтения ограниченного tenant snapshot зарегистрированного источника."""

    def capture(
        self, manifest: SourceManifest, table: CdcTable, secret: str
    ) -> CdcSnapshot:
        """Читает источник; секрет используется только во время вызова."""
        ...


class CdcSession(Protocol):
    """Заблокированная UoW одного потока tenant/source; commit на выходе."""

    @property
    def generation(self) -> int:
        """Последний принятый номер capture (0 до первого снимка)."""
        ...

    def latest(self) -> CdcSnapshot | None:
        """Возвращает baseline, принятый последним commit, либо None."""
        ...

    def save(self, snapshot: CdcSnapshot, batch: CdcBatch, event: BrainEvent) -> None:
        """Атомарно сохраняет baseline, batch/epoch и immutable envelope."""
        ...

    def pending(self) -> BrainEvent | None:
        """Возвращает ранний неопубликованный envelope, не пересобирая его."""
        ...

    def mark_published(self, event_id: str) -> None:
        """Помечает текущую голову только после успешного publish транспорта."""
        ...


class CdcCheckpointStore(Protocol):
    """Порт durable checkpoint; begin блокирует поток ДО чтения источника."""

    def begin(
        self, scope: TenantScope, source_id: str, table: CdcTable
    ) -> AbstractContextManager[CdcSession]:
        """Открывает tenant UoW с пиннингом конфигурации таблицы."""
        ...

    def events(self, scope: TenantScope, source_id: str) -> tuple[BrainEvent, ...]:
        """Читает удерживаемые envelope в capture-порядке (replay/диагностика)."""
        ...


def register_cdc_events(registry: EventTypeRegistry) -> None:
    """Регистрирует wire-контракт data.delta v1 в реестре CH-001."""
    registry.register(
        "data.delta", version=1, payload_schema=CdcBatch.model_json_schema()
    )


def cdc_topic(tenant_id: str, source_id: str) -> str:
    """Возвращает стабильный короткий топик одного tenant/source без сырых имён."""
    encoded = json.dumps([tenant_id, source_id], separators=(",", ":")).encode()
    return "cdc_" + hashlib.sha256(encoded).hexdigest()[:32]


def decode_cdc_event(event: BrainEvent) -> CdcBatch:
    """Декодирует canonical DataDelta без вызова downstream сервиса.

    Raises:
        FaultError: cdc.invalid_event — неверный wire-тип или tenant/epoch.
    """
    if event.type != "data.delta" or event.version != 1:
        raise_fault("cdc.invalid_event", "ожидается data.delta v1")
    try:
        batch = CdcBatch.model_validate(event.payload)
    except ValidationError as exc:
        raise FaultError(
            new_fault("cdc.invalid_event", "невалидный CDC payload")
        ) from exc
    if (
        batch.epoch.tenant_id != event.context.tenant_id
        or batch.source_id != event.subject.id
    ):
        raise_fault("cdc.invalid_event", "context/subject не соответствуют CDC batch")
    return batch


def _index(
    rows: tuple[dict[str, object], ...], table: CdcTable
) -> dict[str, dict[str, object]]:
    """Индексирует JSON PK без коллизий составного ключа и тихих дублей."""
    indexed: dict[str, dict[str, object]] = {}
    for row in rows:
        values = tuple(row.get(name) for name in table.primary_key)
        if any(value is None for value in values):
            raise_fault("cdc.schema_changed", "snapshot содержит NULL/отсутствующий PK")
        key = json.dumps(values, sort_keys=True, separators=(",", ":"), allow_nan=False)
        if key in indexed:
            raise_fault("cdc.schema_changed", "snapshot содержит повтор PK")
        indexed[key] = row
    return indexed


def _batch(
    scope: TenantScope,
    source_id: str,
    table: CdcTable,
    previous: CdcSnapshot | None,
    snapshot: CdcSnapshot,
    generation: int,
) -> CdcBatch | None:
    """Вычисляет изменения наблюдённых snapshot; не реконструирует WAL события."""
    before = _index(previous.rows if previous else (), table)
    after = _index(snapshot.rows, table)
    rows = tuple(after[key] for key in sorted(after) if before.get(key) != after[key])
    deleted = tuple(
        {name: str(before[key][name]) for name in table.primary_key}
        for key in sorted(before.keys() - after.keys())
    )
    if not rows and not deleted:
        return None
    version = f"{generation:020d}"
    epoch_id = f"{cdc_topic(scope.tenant_id, source_id)}_{version}"
    provenance = BrainProvenance(
        source=f"data-source:{source_id}",
        producer="brain-data.cdc",
        inputs=(source_id,),
        created_at=snapshot.window_end,
    )
    epoch = EnterpriseEpoch(
        id=epoch_id,
        tenant_id=scope.tenant_id,
        epoch_class="BEST_EFFORT",
        window_start=snapshot.window_start,
        window_end=snapshot.window_end,
        positions=(
            EpochPosition(
                source_id=source_id,
                kind="pg_lsn",
                value=snapshot.lsn,
                accuracy="lower_bound",
            ),
        ),
        provenance=provenance,
    )
    delta = DataDelta(source_epoch=epoch_id, rows=rows, deleted=deleted)
    return CdcBatch(
        source_id=source_id,
        source_version=version,
        table=table,
        epoch=epoch,
        delta=delta,
    )


class CdcIngestor:
    """Захват и публикация — две durable стадии, зависимости только через порты."""

    def __init__(
        self,
        context: BrainContext,
        registry: SourceRegistry,
        secrets: SecretStore,
        reader: SnapshotReader,
        checkpoints: CdcCheckpointStore,
        transport: EventTransport,
    ) -> None:
        """Проверяет общий tenant до первого обращения к источнику."""
        if context.tenant_id != registry.scope.tenant_id:
            raise_fault(
                "scope.escalation_denied", "контекст CDC не совпадает с реестром"
            )
        self._context = context
        self._registry = registry
        self._secrets = secrets
        self._reader = reader
        self._checkpoints = checkpoints
        self._transport = transport

    def _source(self, source_id: str) -> SourceManifest:
        """Авторизует зарегистрированный PG CDC source до обращения к секрету."""
        manifest = self._registry.authorize_operation(source_id, "cdc_subscribe")
        if manifest.kind != "postgresql" or manifest.status != "REGISTERED":
            raise_fault("cdc.invalid_source", "нужен активный PostgreSQL CDC источник")
        return manifest

    def capture(self, source_id: str, table: CdcTable) -> CdcBatch | None:
        """Фиксирует snapshot+delta+envelope одной UoW; неизменившийся — no-op."""
        manifest = self._source(source_id)
        scope = self._registry.scope
        with self._checkpoints.begin(scope, source_id, table) as session:
            snapshot = self._reader.capture(
                manifest, table, self._secrets.get(manifest.credential_ref)
            )
            batch = _batch(
                scope,
                source_id,
                table,
                session.latest(),
                snapshot,
                session.generation + 1,
            )
            if batch is None:
                return None
            event = new_event(
                context=self._context,
                type="data.delta",
                version=1,
                subject_type="data_source",
                subject_id=source_id,
                payload=batch.model_dump(mode="json"),
                provenance=batch.epoch.provenance,
                occurred_at=snapshot.window_end,
                observed_at=snapshot.window_end,
            )
            event = event.model_copy(update={"id": f"event_{batch.epoch.id}"})
            session.save(snapshot, batch, event)
            return batch

    def dispatch(
        self, source_id: str, table: CdcTable, *, max_events: int = 100
    ) -> tuple[int, ...]:
        """Публикует головы последовательно; повтор commit безопасен по event id."""
        self._source(source_id)
        if not 1 <= max_events <= 10000:
            raise_fault("cdc.invalid_event", "max_events вне 1..10000")
        positions: list[int] = []
        scope = self._registry.scope
        for _ in range(max_events):
            with self._checkpoints.begin(scope, source_id, table) as session:
                event = session.pending()
                if event is None:
                    break
                position = self._transport.publish(
                    scope, cdc_topic(scope.tenant_id, source_id), event
                )
                session.mark_published(event.id)
                positions.append(position)
        return tuple(positions)
