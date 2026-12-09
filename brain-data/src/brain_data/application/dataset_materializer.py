"""Материализатор датасета: срез источника → артефакт на epoch (CH-010).

Материализация — операция, превращающая срез источника в воспроизводимый
:class:`~brain_data.domain.dataset.DatasetArtifact`, пиненный на конкретный
``EnterpriseEpoch`` (INV-DATA-004). Реализация — вариант 2 design.md
(«материализация в момент среза»): одна операция читает живой источник и тем же
моментом создаёт epoch через координатор CH-008 — датасет пинит созданный epoch,
манифест несёт его id и класс. Семантика — best-effort окно среза CH-008;
воспроизводимость (INV-DATA-003) обеспечивается ХРАНЕНИЕМ артефакта.

Порт :class:`DatasetMaterializer` — граница application; адаптер живого чтения
(PostgreSQL первым) — в infrastructure. Клон-материализатор (переигрывание
истории на прошлый epoch из ZFS-клона) — второй адаптер, приходит с CH-009a
(разморозка brain-storage): здесь объявлен только порт-слот
(:class:`CloneMaterializer`), реализации нет. Материализация на прошлый epoch
без клона отвергается честно (``dataset.epoch_not_current``) с явным указанием
недостающей способности.

Слоистость (§20): материализатор живёт в application и зависит только от портов —
координатора epoch (CH-008), реестра/секретов (CH-007), читателя строк
(:class:`RowReader`), писателя артефакта (:class:`DatasetWriter`) и каталога
(:class:`DatasetCatalog`). Тяжёлые драйверы (psycopg, pyarrow) — за адаптерами в
infrastructure; материализатор их не импортирует.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol
from uuid import uuid4

from brain_fabric.domain.fault import raise_fault
from brain_fabric.domain.provenance import BrainProvenance

from brain_data.domain.dataset import (
    DataProductManifest,
    DatasetArtifact,
    DatasetSelector,
)

if TYPE_CHECKING:
    from brain_data.application.epoch_coordinator import EpochCoordinator
    from brain_data.application.registry import Clock, SourceRegistry
    from brain_data.application.secrets import SecretStore
    from brain_data.domain.epoch import EnterpriseEpoch
    from brain_data.domain.schema_artifact import TableSchema

# Недостающая способность, называемая при отказе материализации на прошлый epoch
# (спек-дельта: отказ явно называет клон-материализатор). Приходит с CH-009a.
_CLONE_CAPABILITY = "clone-materializer (CH-009a, разморозка brain-storage)"


class RowRead(Protocol):
    """Результат чтения строк источника: схема таблицы, строки, счётчик.

    Читатель возвращает готовую схему материализованной таблицы (по discovery
    CH-007, суженную до колонок селектора) и строки как кортежи значений. Счётчик
    строк снимается читателем и обязан сойтись со фактически записанным (проверка
    при записи, :meth:`DatasetWriter.write`).
    """

    @property
    def schema(self) -> TableSchema:
        """Схема материализованной таблицы (колонки селектора, по CH-007)."""
        ...

    @property
    def rows(self) -> tuple[tuple[object, ...], ...]:
        """Строки датасета как кортежи значений (порядок колонок схемы)."""
        ...


class RowReader(Protocol):
    """Порт чтения строк живого источника по селектору.

    Секрет (DSN) приходит аргументом в момент вызова — читатель его не хранит и
    не извлекает сам (за извлечение из ``SecretStore`` отвечает материализатор,
    design.md §1). Тяжёлый драйвер (psycopg) — за адаптером в infrastructure.
    """

    def read(self, selector: DatasetSelector, secret: str) -> RowRead:
        """Читает строки таблицы источника по селектору (колонки, фильтр).

        Args:
            selector: что читать (источник, таблица, колонки, фильтр).
            secret: DSN источника из ``SecretStore`` — только на время вызова.

        Returns:
            :class:`RowRead` — схема, строки и счётчик прочитанного.

        Raises:
            Exception: ошибка соединения или чтения — не глотается.
        """
        ...


class DatasetWriter(Protocol):
    """Порт записи содержимого датасета с проверкой счётчика строк.

    Реализация (Parquet за optional-extra ``datasets``) пишет строки в файл,
    считает контрольную сумму содержимого и проверяет счётчик строк манифеста
    против фактически записанных строк — несхождение отвергается
    (``dataset.manifest_mismatch``), не тихая правка (спек-дельта
    data-product-manifest).
    """

    def write(self, manifest: DataProductManifest, rows: RowRead) -> DatasetArtifact:
        """Пишет содержимое датасета и возвращает артефакт с контрольной суммой.

        Args:
            manifest: манифест датасета (несёт заявленный ``row_count``).
            rows: прочитанные строки и схема.

        Returns:
            :class:`DatasetArtifact` — манифест, путь содержимого и контрольная
            сумма (sha256).

        Raises:
            FaultError: ``dataset.manifest_mismatch`` — ``manifest.row_count`` не
                равен фактическому числу записанных строк (несхождение манифеста
                с содержимым; отказ записи, не тихая правка).
        """
        ...


class DatasetCatalog(Protocol):
    """Порт каталога датасетов под скоупом: версии и уникальность пары.

    Каталог — точка истины версионирования: присваивает монотонный номер версии
    в рамках (селектор, арендатор) АТОМАРНО в момент регистрации (``register``
    возвращает артефакт с присвоенной версией — не по отдельному чтению, гонка
    монотонности исключена) и отвергает повторную материализацию пары (селектор,
    epoch) — дубль, не тихая перезапись (design.md решение 2). Эталонное
    принуждение — PostgreSQL под RLS + аудит записи; InMemory той же формы — для
    юнита.
    """

    def next_version(self, selector_fingerprint: str) -> int:
        """Возвращает подсказку следующего номера версии отпечатка (≥ 1).

        Информационная подсказка (``max(version) + 1``); авторитетное присвоение —
        на сторе в момент вставки, поэтому провизорный номер манифеста может быть
        скорректирован при регистрации.
        """
        ...

    def register(self, artifact: DatasetArtifact) -> DatasetArtifact:
        """Регистрирует артефакт в каталоге с аудитом записи.

        Raises:
            FaultError: ``dataset.duplicate`` — пара (селектор, epoch) уже есть
                (повторная материализация той же пары отвергается);
                ``scope.escalation_denied`` — арендатор артефакта не совпадает со
                скоупом каталога.
        """
        ...


class CloneMaterializer(Protocol):
    """Порт-слот клон-материализатора: переигрывание истории на прошлый epoch.

    Второй адаптер материализации (CH-009a, разморозка brain-storage): читает
    прошлое состояние источника из ZFS-клона снапшота, привязанного к прошлому
    epoch, — честный time-travel. Здесь объявлен только порт; реализации нет
    (design.md: «шов для клона остаётся»). До его появления материализация на
    прошлый epoch отвергается ``dataset.epoch_not_current`` с указанием этой
    недостающей способности.
    """

    def materialize_at(
        self, selector: DatasetSelector, epoch: EnterpriseEpoch
    ) -> DatasetArtifact:
        """Материализует датасет на прошлый ``epoch`` из клона снапшота (CH-009a).

        Args:
            selector: что материализуем.
            epoch: прошлый epoch, к которому привязан клон снапшота.

        Returns:
            :class:`DatasetArtifact`, пиненный на переданный прошлый epoch.
        """
        ...


class DatasetMaterializer:
    """Материализует датасет в момент среза: чтение + epoch одной операцией.

    Вариант 2 design.md: :meth:`materialize` читает живой источник и тем же
    моментом создаёт epoch (координатор CH-008) — датасет пинит созданный epoch.
    :meth:`materialize_at` (материализация на прошлый epoch) отвергается
    ``dataset.epoch_not_current``, пока не подключён клон-материализатор (CH-009a)
    — переигрывание истории придёт с ним.

    Скоуп — скоуп реестра (единый источник истины, паттерн координатора CH-008):
    ``materialize`` не принимает скоуп аргументом. Секрет источника берётся из
    ``SecretStore`` в момент чтения и читателю передаётся аргументом — между
    вызовами не хранится (design.md §1).
    """

    def __init__(
        self,
        registry: SourceRegistry,
        coordinator: EpochCoordinator,
        reader: RowReader,
        writer: DatasetWriter,
        catalog: DatasetCatalog,
        secrets: SecretStore,
        clock: Clock,
        *,
        clone: CloneMaterializer | None = None,
    ) -> None:
        """Собирает материализатор из портов реестра/координатора/чтения/записи.

        Args:
            registry: реестр источников (CH-007) — разрешение источника и точка
                истины скоупа (``registry.scope``).
            coordinator: координатор epoch (CH-008) — создаёт epoch тем же
                моментом, что и чтение (материализация в момент среза).
            reader: читатель строк живого источника по селектору.
            writer: писатель содержимого с проверкой счётчика строк.
            catalog: каталог датасетов — версии и уникальность пары.
            secrets: хранилище секретов — DSN источника в момент чтения.
            clock: часы — момент провенанса манифеста.
            clone: клон-материализатор (CH-009a) — слот для переигрывания
                истории; ``None`` до разморозки brain-storage.
        """
        self._registry = registry
        self._coordinator = coordinator
        self._reader = reader
        self._writer = writer
        self._catalog = catalog
        self._secrets = secrets
        self._clock = clock
        self._clone = clone

    def materialize(self, selector: DatasetSelector) -> DatasetArtifact:
        """Материализует датасет в момент среза: чтение источника + новый epoch.

        Одна операция: разрешается источник по реестру (иначе
        ``source.not_registered`` без обращения к источнику), читаются строки
        живого источника, и тем же моментом создаётся epoch через координатор —
        датасет пинит созданный epoch. Манифест несёт id и класс epoch, схему
        (по CH-007), счётчик строк и полноту провенанса; версия — монотонная от
        каталога. Артефакт пишется с проверкой счётчика строк и регистрируется в
        каталоге (уникальность пары, аудит).

        Датасет без epoch не существует ни в каком исходе: epoch создаётся до
        сборки манифеста, а провал чтения/записи поднимается исключением до
        создания артефакта (спек-дельта dataset-materialization).

        Args:
            selector: что материализуем (источник, таблица, колонки, фильтр).

        Returns:
            Зарегистрированный :class:`DatasetArtifact`, пиненный на созданный
            epoch.

        Raises:
            FaultError: ``source.not_registered`` — источник не в реестре;
                ``dataset.duplicate`` — пара (селектор, epoch) уже в каталоге;
                ``dataset.manifest_mismatch`` — счётчик строк не сошёлся при
                записи.
        """
        manifest = self._registry.get(selector.source_id)
        secret = self._secrets.get(manifest.credential_ref)
        rows = self._reader.read(selector, secret)
        epoch = self._coordinator.create_epoch()
        product = self._build_manifest(selector, epoch, rows)
        artifact = self._writer.write(product, rows)
        return self._catalog.register(artifact)

    def materialize_at(
        self, selector: DatasetSelector, epoch: EnterpriseEpoch
    ) -> DatasetArtifact:
        """Материализует датасет на прошлый ``epoch`` — требует клон-материализатор.

        Переигрывание истории (чтение прошлого состояния источника) невозможно из
        живого источника: обычный PostgreSQL/MySQL не умеет time-travel
        (design.md). До подключения клон-материализатора (CH-009a) операция
        отвергается ``dataset.epoch_not_current`` — честный отказ, а не молчаливая
        подмена «сейчас». Отказ явно называет недостающую способность.

        Args:
            selector: что материализуем.
            epoch: прошлый epoch, на который запрошена материализация.

        Returns:
            :class:`DatasetArtifact`, пиненный на ``epoch`` — только когда
            клон-материализатор подключён.

        Raises:
            FaultError: ``dataset.epoch_not_current`` — клон-материализатор не
                подключён (переигрывание истории недоступно; недостающая
                способность названа).
        """
        if self._clone is None:
            raise_fault(
                "dataset.epoch_not_current",
                f"материализация на прошлый epoch {epoch.id!r} недоступна:"
                f" требуется {_CLONE_CAPABILITY}",
            )
        return self._clone.materialize_at(selector, epoch)

    def _build_manifest(
        self,
        selector: DatasetSelector,
        epoch: EnterpriseEpoch,
        rows: RowRead,
    ) -> DataProductManifest:
        """Собирает манифест датасета из селектора, epoch и прочитанных строк.

        Версия — провизорная подсказка каталога (``next_version``) в рамках
        отпечатка селектора; авторитетный номер присваивает каталог атомарно в
        момент регистрации (``register`` возвращает артефакт с присвоенной
        версией) — гонка монотонности исключена. Счётчик строк — фактически
        прочитанный (сойдётся с содержимым при записи).
        Полнота провенанса для MVP — 1.0 (весь датасет из одного источника с
        зарегистрированным провенансом, design.md решение 3). Провенанс манифеста
        несёт ``inputs = (source_id, epoch_id)`` (спек-дельта data-product-manifest).
        """
        fingerprint = selector.fingerprint()
        version = self._catalog.next_version(fingerprint)
        dataset_id = f"ds_{uuid4().hex}"
        return DataProductManifest(
            dataset_id=dataset_id,
            tenant_id=epoch.tenant_id,
            source_id=selector.source_id,
            epoch_id=epoch.id,
            epoch_class=epoch.epoch_class,
            selector_fingerprint=fingerprint,
            schema=rows.schema,
            row_count=len(rows.rows),
            provenance_completeness=1.0,
            version=version,
            provenance=BrainProvenance(
                source=f"dataset:{dataset_id}",
                producer="brain-data",
                inputs=(selector.source_id, epoch.id),
                created_at=self._clock.now(),
            ),
        )


__all__ = [
    "CloneMaterializer",
    "DatasetCatalog",
    "DatasetMaterializer",
    "DatasetWriter",
    "RowRead",
    "RowReader",
]
