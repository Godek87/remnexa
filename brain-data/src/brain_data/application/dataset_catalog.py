"""Каталог датасетов: версии, уникальность пары, аудит записи (application, CH-010).

:class:`DatasetCatalogService` — реализация порта
:class:`~brain_data.application.dataset_materializer.DatasetCatalog`: точка истины
версионирования и уникальности. Скоуп выводится из контекста (CH-002), как у
:class:`~brain_data.application.registry.SourceRegistry`; регистрация артефакта
пишется в append-only аудит (CH-003) — секрета там нет по построению (артефакт
ссылается на источник по ``source_id``, DSN в нём отсутствует).

Версионирование (design.md решение 2):
* :meth:`next_version` — подсказка следующего номера в рамках (селектор,
  арендатор): ``max(version) + 1`` по отпечатку селектора в скоупе. Носит
  информационный характер; авторитетное присвоение — атомарно на сторе в момент
  вставки (``INSERT … SELECT MAX(version)+1``), а не по отдельному чтению — это
  исключает гонку монотонности (Important ревью F1);
* :meth:`register` — уникальность пары (селектор, epoch) и монотонность версии:
  дубль пары отвергается ``dataset.duplicate`` стором (UNIQUE в PostgreSQL /
  проверка в InMemory), версия присваивается стором и возвращается в артефакте;
* :meth:`compare_versions` — механический дифф двух версий одного селектора
  (epoch, счётчик строк, колонки схемы): достаёт манифесты из каталога в скоупе и
  вызывает доменную :func:`~brain_data.domain.dataset.compare_versions`.

Слоистость (§20): сервис зависит только от портов — скоупленного стора каталога
(:class:`DatasetCatalogStore`) и аудита (:class:`AuditSink`); тяжёлый драйвер
(psycopg) — за адаптером стора в infrastructure.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol
from uuid import uuid4

from brain_fabric.domain.audit import AuditRecord
from brain_fabric.domain.scope import TenantScope

from brain_data.domain.dataset import compare_versions

if TYPE_CHECKING:
    from brain_fabric.domain.context import BrainContext

    from brain_data.application.registry import AuditSink, Clock
    from brain_data.domain.dataset import DatasetArtifact, VersionDiff


class DatasetCatalogStore(Protocol):
    """Порт скоупленного хранилища артефактов датасетов (форма CH-002)."""

    def max_version(self, scope: TenantScope | None, selector_fingerprint: str) -> int:
        """Возвращает максимальный номер версии отпечатка в скоупе (0 если нет)."""
        ...

    def insert(
        self, scope: TenantScope | None, artifact: DatasetArtifact
    ) -> DatasetArtifact:
        """Вставляет артефакт; дубль пары (селектор, epoch) отвергается."""
        ...

    def read(self, scope: TenantScope | None) -> list[DatasetArtifact]:
        """Возвращает артефакты только своего арендатора."""
        ...


class DatasetCatalogService:
    """Каталог датасетов: версии, уникальность пары и аудит записи в скоупе."""

    def __init__(
        self,
        context: BrainContext,
        store: DatasetCatalogStore,
        audit: AuditSink,
        clock: Clock,
    ) -> None:
        """Собирает каталог из контекста и портов хранилища/аудита/часов.

        Скоуп выводится из ``context`` (CH-002): все операции каталога идут в
        скоупе арендатора контекста — рассинхрон источников среза и арендатора
        датасета невозможен по построению.
        """
        self._context = context
        self._scope = TenantScope.from_context(context)
        self._store = store
        self._audit = audit
        self._clock = clock

    @property
    def scope(self) -> TenantScope:
        """Скоуп арендатора каталога (выведен из контекста при сборке, CH-002)."""
        return self._scope

    def next_version(self, selector_fingerprint: str) -> int:
        """Возвращает следующий номер версии отпечатка селектора (≥ 1).

        Монотонный в рамках (селектор, арендатор): ``max(version) + 1`` по
        отпечатку в скоупе (design.md решение 2). Первая версия селектора — 1.
        """
        return self._store.max_version(self._scope, selector_fingerprint) + 1

    def compare_versions(
        self, selector_fingerprint: str, older: int, newer: int
    ) -> VersionDiff:
        """Сравнивает версии ``older`` и ``newer`` одного селектора в скоупе.

        Достаёт манифесты обеих версий по отпечатку селектора из скоупленного
        каталога (только свой арендатор) и вызывает доменную
        :func:`~brain_data.domain.dataset.compare_versions` — механический дифф по
        epoch, счётчику строк и колонкам схемы (design.md решение 4). Само
        сравнение чистое (домен); каталог отвечает лишь за разрешение версий к
        манифестам в скоупе.

        Args:
            selector_fingerprint: отпечаток селектора (ключ версионирования).
            older: номер ранней версии.
            newer: номер поздней версии.

        Returns:
            :class:`~brain_data.domain.dataset.VersionDiff` — различия версий.

        Raises:
            ValueError: версии ``older``/``newer`` нет в каталоге для отпечатка
                (программная ошибка вызова — нет такой версии селектора); либо
                манифесты разных отпечатков (поднимается доменной функцией).
        """
        by_version = {
            artifact.manifest.version: artifact.manifest
            for artifact in self._store.read(self._scope)
            if artifact.manifest.selector_fingerprint == selector_fingerprint
        }
        if older not in by_version or newer not in by_version:
            msg = (
                f"версия {older if older not in by_version else newer} отпечатка"
                f" {selector_fingerprint!r} не найдена в каталоге"
            )
            raise ValueError(msg)
        return compare_versions(by_version[older], by_version[newer])

    def register(self, artifact: DatasetArtifact) -> DatasetArtifact:
        """Регистрирует артефакт в каталоге: уникальность пары + запись аудита.

        Артефакт уже несёт ``tenant_id`` (в манифесте) и ``BrainProvenance``
        (материализация — артефакт); стор отвергает чужой арендатор и дубль пары
        (селектор, epoch). В аудит уходит манифест (``after``) — секрета в нём
        нет по построению.

        Raises:
            FaultError: ``dataset.duplicate`` — пара (селектор, epoch) уже в
                каталоге; ``scope.escalation_denied`` — арендатор артефакта не
                совпадает со скоупом.
        """
        saved = self._store.insert(self._scope, artifact)
        self._audit.append(
            self._scope,
            AuditRecord(
                id=f"aud_{uuid4().hex}",
                context=self._context,
                actor=self._context.actor,
                object_type="dataset",
                object_id=saved.manifest.dataset_id,
                before=None,
                after=saved.manifest.model_dump(mode="json", by_alias=True),
                result="success",
                recorded_at=self._clock.now(),
            ),
        )
        return saved

    def list_datasets(self) -> list[DatasetArtifact]:
        """Возвращает артефакты датасетов только своего арендатора."""
        return self._store.read(self._scope)


__all__ = ["DatasetCatalogService", "DatasetCatalogStore"]
