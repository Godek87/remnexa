"""Порт проекции и реестр типов проекций (application, CH-011).

Обобщённый контракт data plane волны 1: любая производная форма датасета
(CH-010) строится, валидируется и обновляется через порт :class:`DataProjection`
(build/validate/refresh) — реализации-адаптеры живут в infrastructure (референс
MVP — ``SqlProjection``, PostgreSQL). Типы проекций регистрируются в
:class:`ProjectionTypeRegistry` (паттерн ``EventTypeRegistry``/
``CapabilityHealthRegistry``): пара (тип, адаптер); build по незарегистрированному
типу отвергается ``projection.unknown_type`` с перечнем зарегистрированных типов
в сообщении — до какого-либо построения.

INV-DATA-002 исполняем: проекция никогда не выдаётся за канонический источник.
Артефакт производный по построению (:class:`ProjectionArtifact` без варианта
«канонический»), а гейт :func:`ensure_canonical_source` отвергает попытку
использовать артефакт как источник чтения ``projection.not_canonical`` —
провенанс при этом продолжает указывать на датасет-источник. SourceRegistry
(CH-007) не меняется: у проекции нет source-манифеста по построению.
"""

from typing import TYPE_CHECKING, Protocol

from brain_fabric.domain.fault import raise_fault

if TYPE_CHECKING:
    from brain_data.domain.dataset import DatasetArtifact
    from brain_data.domain.projection import (
        DataDelta,
        ProjectionArtifact,
        ProjectionSpec,
        ProjectionType,
        ValidationResult,
    )


class DataProjection(Protocol):
    """Порт производной формы данных: build/validate/refresh (design.md решение 2).

    Адаптер типа проекции реализует три операции над артефактом проекции. Тяжёлое
    (соединение, запись таблицы, чтение Parquet) — за реализацией в
    infrastructure; порт их форму не диктует.
    """

    def build(
        self, spec: ProjectionSpec, dataset: DatasetArtifact
    ) -> ProjectionArtifact:
        """Строит артефакт проекции из датасета по спецификации.

        Результат несёт провенанс с ``inputs = (dataset_id,)`` и версию —
        проекция производна по построению (INV-DATA-002).
        """
        ...

    def validate(self, artifact: ProjectionArtifact) -> ValidationResult:
        """Проверяет проекцию против источника: счётчики, идентичность, схема."""
        ...

    def refresh(
        self, artifact: ProjectionArtifact, delta: DataDelta
    ) -> ProjectionArtifact:
        """Применяет дельту и возвращает артефакт следующей версии.

        Прежняя версия иммутабельна (как у датасетов CH-010).
        """
        ...


class ProjectionTypeRegistry:
    """Реестр типов проекций: пары (тип, адаптер), паттерн реестров brain-fabric.

    Единственная точка истины о том, какие типы проекций умеет строить система.
    Правило фабрики: build по незарегистрированному типу отвергается
    ``projection.unknown_type`` до построения — с перечнем зарегистрированных
    типов в сообщении (для диагностики, spec.md сценарий «Незарегистрированный
    тип отвергается»). Регистрация записи иммутабельна: повторная регистрация
    того же типа другим адаптером — ошибка программирования, а не BrainFault
    (как у ``EventTypeRegistry``).
    """

    def __init__(self) -> None:
        """Создаёт пустой реестр типов проекций."""
        self._adapters: dict[ProjectionType, DataProjection] = {}

    def register(
        self, projection_type: ProjectionType, adapter: DataProjection
    ) -> None:
        """Регистрирует адаптер для типа проекции.

        Args:
            projection_type: тип проекции (один из восьми ``ProjectionType``).
            adapter: реализация порта :class:`DataProjection` для этого типа.

        Raises:
            ValueError: тип уже зарегистрирован другим адаптером — иммутабельность
                записей реестра (несовместимая перерегистрация запрещена).
        """
        existing = self._adapters.get(projection_type)
        if existing is not None and existing is not adapter:
            msg = (
                f"тип проекции {projection_type!r} уже зарегистрирован другим "
                "адаптером; перерегистрация запрещена"
            )
            raise ValueError(msg)
        self._adapters[projection_type] = adapter

    def is_registered(self, projection_type: ProjectionType) -> bool:
        """Отвечает, зарегистрирован ли адаптер для типа проекции."""
        return projection_type in self._adapters

    def registered_types(self) -> tuple[ProjectionType, ...]:
        """Возвращает зарегистрированные типы в детерминированном порядке."""
        return tuple(sorted(self._adapters))

    def adapter_for(self, projection_type: ProjectionType) -> DataProjection:
        """Возвращает адаптер типа проекции для построения.

        Незарегистрированный тип отвергается на границе — до какого-либо
        построения проекции; перечень зарегистрированных типов доступен в
        сообщении для диагностики.

        Args:
            projection_type: тип запрошенной проекции.

        Returns:
            Зарегистрированный адаптер порта :class:`DataProjection`.

        Raises:
            FaultError: ``projection.unknown_type`` — адаптер типа не
                зарегистрирован; сообщение перечисляет зарегистрированные типы.
        """
        adapter = self._adapters.get(projection_type)
        if adapter is None:
            registered = ", ".join(self.registered_types()) or "нет"
            raise_fault(
                "projection.unknown_type",
                f"тип проекции не зарегистрирован: {projection_type!r}; "
                f"зарегистрированные типы: {registered}",
            )
        return adapter

    def build(
        self, spec: ProjectionSpec, dataset: DatasetArtifact
    ) -> ProjectionArtifact:
        """Строит проекцию адаптером её типа (или отвергает незарегистрированный).

        Разрешает тип спецификации к адаптеру (``projection.unknown_type`` для
        незарегистрированного — до построения) и делегирует ему построение.

        Raises:
            FaultError: ``projection.unknown_type`` — тип ``spec`` не
                зарегистрирован.
        """
        return self.adapter_for(spec.projection_type).build(spec, dataset)


def ensure_canonical_source(artifact: ProjectionArtifact) -> None:
    """Гейт INV-DATA-002: артефакт проекции — не канонический источник чтения.

    Потребители зовут гейт перед тем, как использовать артефакт «как канон»
    (например, зарегистрировать как источник чтения). Артефакт проекции
    производен по построению, поэтому гейт всегда отвергает попытку
    ``projection.not_canonical``: у проекции нет source-манифеста, а её
    провенанс продолжает указывать на датасет-источник (``inputs`` несёт
    ``dataset_id``). SourceRegistry (CH-007) при этом не трогается — проекция
    не может быть в нём зарегистрирована по построению.

    Args:
        artifact: артефакт проекции, который пытаются выдать за канон.

    Raises:
        FaultError: ``projection.not_canonical`` — всегда; проекция никогда не
            становится каноническим источником (spec.md, негативный сценарий).
    """
    raise_fault(
        "projection.not_canonical",
        f"проекция {artifact.projection_id!r} не может быть каноническим "
        f"источником (INV-DATA-002); провенанс указывает на датасет "
        f"{artifact.dataset_id!r}",
    )


def ensure_no_unhandled_deletes(delta: DataDelta) -> None:
    """Гейт M3 (fix-раунд 1 CH-015): refresh не теряет удаления молча.

    Реализация порта :class:`DataProjection`, НЕ обрабатывающая удаления, зовёт
    гейт в начале ``refresh``: непустой ``delta.deleted`` отвергается явным
    отказом, а не игнорируется (рулинг контроллера — тихое игнорирование
    запрещено). Путь удалений (tombstone-первым, чистка производных chunks,
    компаратор доминирования CH-014) — ``RevectorizationService`` CH-015;
    прямой refresh с удалениями — отказ.

    Args:
        delta: дельта, поданная в ``refresh`` реализации без обработки удалений.

    Raises:
        FaultError: ``projection.deleted_unsupported`` — дельта несёт удалённые
            ключи, которые реализация не обрабатывает.
    """
    if delta.deleted:
        raise_fault(
            "projection.deleted_unsupported",
            f"refresh этой реализации не обрабатывает удаления "
            f"({len(delta.deleted)} ключей в delta.deleted): путь удалений — "
            "RevectorizationService CH-015 (tombstone-первым); тихая потеря "
            "удалений запрещена",
        )


__all__ = [
    "DataProjection",
    "ProjectionTypeRegistry",
    "ensure_canonical_source",
    "ensure_no_unhandled_deletes",
]
