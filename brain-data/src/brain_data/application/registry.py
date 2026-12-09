"""Реестр источников данных (application, CH-007).

Реестр — единственная точка истины о том, какие источники известны системе.
Правило фабрики: данные не читаются «просто так» — чтение незарегистрированного
источника отвергается ``source.not_registered`` до какого-либо обращения к
источнику. Каждая запись реестра несёт ``BrainProvenance`` и скоуплена
арендатором (CH-002), а регистрация пишется в append-only аудит (CH-003) —
секрет туда не попадает по построению (в аудит уходит манифест, а в манифесте
секрета нет).

Режим доступа источника явный: операция, несовместимая с режимом (например,
CDC-подписка на ``READ_ONLY`` источник), отвергается ``source.mode_violation``
на реестре (спек-дельта CH-007).

Тяжёлое (соединение, discovery) — за портами коннекторов в infrastructure
(объём D2); реестр их не импортирует.
"""

from typing import TYPE_CHECKING, Protocol
from uuid import uuid4

from brain_fabric.domain.audit import AuditRecord
from brain_fabric.domain.fault import raise_fault
from brain_fabric.domain.scope import TenantScope

from brain_data.domain.source import AccessMode, SourceManifest

if TYPE_CHECKING:
    from datetime import datetime

    from brain_fabric.domain.context import BrainContext


class SourceStore(Protocol):
    """Порт скоупленного хранилища манифестов источников (форма CH-002)."""

    def save(
        self, scope: TenantScope | None, manifest: SourceManifest
    ) -> SourceManifest:
        """Сохраняет манифест в скоупе его арендатора."""
        ...

    def get(self, scope: TenantScope | None, source_id: str) -> SourceManifest | None:
        """Возвращает манифест своего арендатора или ``None``."""
        ...

    def query(self, scope: TenantScope | None) -> list[SourceManifest]:
        """Возвращает манифесты только своего арендатора."""
        ...


class AuditSink(Protocol):
    """Порт append-only аудита (форма ``InMemoryAuditStore`` CH-003)."""

    def append(self, scope: TenantScope | None, record: AuditRecord) -> AuditRecord:
        """Дописывает запись аудита в скоупе её арендатора."""
        ...


class Clock(Protocol):
    """Часы как явная зависимость: домен не зовёт ``datetime.now()`` сам."""

    def now(self) -> datetime:
        """Возвращает текущий момент (aware UTC)."""
        ...


# Операции, требующие потока изменений от источника; допустимы только в режиме
# CDC. Запрос такой операции на источнике вне режима CDC — mode violation.
_CDC_ONLY_OPERATIONS: frozenset[str] = frozenset({"cdc_subscribe"})


class SourceRegistry:
    """Реестр источников: регистрация с провенансом/скоупом/аудитом и чтение."""

    def __init__(
        self,
        context: BrainContext,
        store: SourceStore,
        audit: AuditSink,
        clock: Clock,
    ) -> None:
        """Собирает реестр из контекста и портов хранилища/аудита/часов.

        Скоуп выводится из ``context`` (CH-002): все операции реестра идут в
        скоупе арендатора контекста.
        """
        self._context = context
        self._scope = TenantScope.from_context(context)
        self._store = store
        self._audit = audit
        self._clock = clock

    @property
    def scope(self) -> TenantScope:
        """Скоуп арендатора реестра (выведен из контекста при сборке, CH-002).

        Точка истины скоупа для потребителей реестра (например, координатора
        epoch CH-008): производные артефакты наследуют скоуп реестра, а не
        принимают его отдельным аргументом — рассинхрон источников и арендатора
        невозможен по построению. ``TenantScope`` frozen — наружу отдаётся
        безопасно.
        """
        return self._scope

    def register(self, manifest: SourceManifest) -> SourceManifest:
        """Регистрирует источник: скоуп + провенанс манифеста + запись аудита.

        Манифест уже несёт ``BrainProvenance`` (регистрация — артефакт) и
        ``tenant_id``; хранилище отвергает манифест чужого арендатора. В аудит
        уходит сам манифест (``after``) — секрета в нём нет по построению.

        Raises:
            FaultError: ``scope.escalation_denied`` — арендатор манифеста не
                совпадает со скоупом контекста.
        """
        saved = self._store.save(self._scope, manifest)
        self._audit.append(
            self._scope,
            AuditRecord(
                id=f"aud_{uuid4().hex}",
                context=self._context,
                actor=self._context.actor,
                object_type="data_source",
                object_id=saved.source_id,
                before=None,
                after=saved.model_dump(mode="json"),
                result="success",
                recorded_at=self._clock.now(),
            ),
        )
        return saved

    def get(self, source_id: str) -> SourceManifest:
        """Возвращает манифест зарегистрированного источника.

        Raises:
            FaultError: ``source.not_registered`` — источник отсутствует в
                реестре скоупа; к самому источнику обращения не происходит.
        """
        manifest = self._store.get(self._scope, source_id)
        if manifest is None:
            raise_fault(
                "source.not_registered",
                f"источник не зарегистрирован: {source_id!r}",
            )
        return manifest

    def list_sources(self) -> list[SourceManifest]:
        """Возвращает манифесты источников только своего арендатора."""
        return self._store.query(self._scope)

    def authorize_operation(self, source_id: str, operation: str) -> SourceManifest:
        """Проверяет допустимость операции над источником по его режиму.

        Сначала источник должен быть зарегистрирован (иначе
        ``source.not_registered`` без обращения к источнику), затем операция
        сверяется с режимом доступа.

        Raises:
            FaultError: ``source.not_registered`` — источник не в реестре;
                ``source.mode_violation`` — операция несовместима с режимом
                (например, ``cdc_subscribe`` на ``READ_ONLY``).
        """
        manifest = self.get(source_id)
        if operation in _CDC_ONLY_OPERATIONS and manifest.mode != "CDC":
            raise_fault(
                "source.mode_violation",
                f"операция {operation!r} несовместима с режимом"
                f" {manifest.mode!r} источника {source_id!r}",
            )
        return manifest


def cdc_only_operations() -> frozenset[str]:
    """Возвращает множество операций, требующих режима CDC (для потребителей)."""
    return _CDC_ONLY_OPERATIONS


__all__ = [
    "AccessMode",
    "AuditSink",
    "Clock",
    "SourceRegistry",
    "SourceStore",
    "cdc_only_operations",
]
