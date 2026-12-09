"""Тест 3.4 CH-010: новый epoch → новая версия, версии сравнимы; дубль пары.

Ровно один тест на Scenario «Новый epoch порождает новую версию, версии
сравнимы» спек-дельты dataset-materialization (привязка — в докстринге). Тот же
селектор материализуется на двух разных epoch → версии V1 и V2 с разными epoch в
манифестах; сравнение уровня каталога возвращает разницу счётчиков и/или схемы;
повторная материализация пары (селектор, epoch V1) отвергается
``dataset.duplicate``.

Вспомогательные тесты закрывают ветки :func:`compare_versions` (закрытие minor
ревью F1: доменная функция была без покрытия) — ``epoch_changed``,
``added_columns``/``removed_columns``, ``ValueError`` на чужих селекторах — и
монотонность присвоения версии каталогом (закрытие Important-находки ревью F1:
гонка монотонности). Всё на InMemory-каталоге (референс той же формы, что
PostgreSQL под RLS) — без живого процесса.
"""

from datetime import UTC, datetime

import pytest
from brain_fabric import (
    BrainProvenance,
    FaultError,
    InMemoryAuditStore,
    TenantScope,
    create_root_context,
)

from brain_data import (
    ColumnInfo,
    DataProductManifest,
    DatasetArtifact,
    DatasetCatalogService,
    InMemoryDatasetCatalogStore,
    TableSchema,
    VersionDiff,
    compare_versions,
)

T1 = datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC)

_SCHEMA_V1 = TableSchema(
    name="orders",
    namespace="public",
    columns=(
        ColumnInfo(name="order_id", data_type="bigint", is_primary_key=True),
        ColumnInfo(name="customer", data_type="text"),
    ),
    primary_key=("order_id",),
)

# Схема V2: колонка `customer` исчезла, появилась `amount` — дифф схемы наблюдаем.
_SCHEMA_V2 = TableSchema(
    name="orders",
    namespace="public",
    columns=(
        ColumnInfo(name="order_id", data_type="bigint", is_primary_key=True),
        ColumnInfo(name="amount", data_type="numeric"),
    ),
    primary_key=("order_id",),
)


class _StepClock:
    """Возрастающие моменты — провенанс аудита наблюдаем."""

    def __init__(self, start: datetime) -> None:
        self._start = start
        self._tick = 0

    def now(self) -> datetime:
        from datetime import timedelta

        moment = self._start + timedelta(seconds=self._tick)
        self._tick += 1
        return moment


def _manifest(
    dataset_id: str,
    *,
    epoch_id: str,
    version: int,
    schema: TableSchema,
    row_count: int,
    fingerprint: str = "fp",
    tenant_id: str = "tenant_a",
) -> DataProductManifest:
    return DataProductManifest(
        dataset_id=dataset_id,
        tenant_id=tenant_id,
        source_id="src_pg",
        epoch_id=epoch_id,
        epoch_class="STRICT",
        selector_fingerprint=fingerprint,
        schema=schema,
        row_count=row_count,
        provenance_completeness=1.0,
        version=version,
        provenance=BrainProvenance(
            source=f"dataset:{dataset_id}",
            producer="brain-data",
            inputs=("src_pg", epoch_id),
            created_at=T1,
        ),
    )


def _artifact(manifest: DataProductManifest) -> DatasetArtifact:
    return DatasetArtifact(
        manifest=manifest,
        content_path=f"/tmp/{manifest.dataset_id}.parquet",  # noqa: S108 — фейковый путь для InMemory-каталога, файл не пишется
        checksum="0" * 64,
    )


def _catalog() -> DatasetCatalogService:
    ctx = create_root_context(tenant_id="tenant_a", actor="data_admin")
    return DatasetCatalogService(
        context=ctx,
        store=InMemoryDatasetCatalogStore(),
        audit=InMemoryAuditStore(),
        clock=_StepClock(T1),
    )


def test_new_epoch_makes_new_version_versions_comparable_duplicate_rejected() -> None:
    """Scenario: Новый epoch порождает новую версию, версии сравнимы.

    WHEN тот же селектор материализован на двух разных epoch — THEN существуют
    версии V1 и V2 с разными epoch в манифестах — AND сравнение версий возвращает
    разницу счётчиков строк и/или схемы — AND повторная материализация пары
    (селектор, epoch V1) отвергается.
    """
    catalog = _catalog()

    # V1 на epoch epc_1 (провизорная версия 1 — присвоение authoritative каталогом).
    v1 = catalog.register(
        _artifact(
            _manifest(
                "ds_v1", epoch_id="epc_1", version=1, schema=_SCHEMA_V1, row_count=3
            )
        )
    )
    # V2 на другом epoch epc_2 — новая версия (монотонно), другой epoch в манифесте.
    v2 = catalog.register(
        _artifact(
            _manifest(
                "ds_v2", epoch_id="epc_2", version=1, schema=_SCHEMA_V2, row_count=5
            )
        )
    )

    # Версии V1 и V2 существуют с разными epoch и монотонно растущими номерами.
    assert v1.manifest.version == 1
    assert v2.manifest.version == 2
    assert v1.manifest.epoch_id != v2.manifest.epoch_id

    # Сравнение уровня каталога достаёт манифесты и вызывает доменную функцию.
    diff = catalog.compare_versions("fp", 1, 2)
    assert diff.epoch_changed is True
    assert diff.row_count_delta == 2  # 5 − 3
    assert diff.added_columns == ("amount",)
    assert diff.removed_columns == ("customer",)

    # Повторная материализация пары (селектор, epoch V1) отвергается дублем.
    with pytest.raises(FaultError) as excinfo:
        catalog.register(
            _artifact(
                _manifest(
                    "ds_dup",
                    epoch_id="epc_1",
                    version=1,
                    schema=_SCHEMA_V1,
                    row_count=3,
                )
            )
        )
    assert excinfo.value.fault.type == "dataset.duplicate"


def test_catalog_assigns_monotonic_version_ignoring_provisional() -> None:
    """Каталог присваивает версию монотонно, игнорируя провизорный номер манифеста.

    Закрытие Important ревью F1 (гонка монотонности): версия присваивается
    каталогом атомарно в момент вставки, а не берётся из манифеста «как есть».
    Две последовательные вставки того же отпечатка с одинаковым провизорным
    номером получают 1 и 2 — монотонно, без коллизии.
    """
    catalog = _catalog()

    first = catalog.register(
        _artifact(
            _manifest(
                "ds_a", epoch_id="epc_1", version=1, schema=_SCHEMA_V1, row_count=1
            )
        )
    )
    # Провизорная версия снова 1 (как получилось бы при гонке чтения MAX) —
    # каталог обязан присвоить 2, а не принять коллизию.
    second = catalog.register(
        _artifact(
            _manifest(
                "ds_b", epoch_id="epc_2", version=1, schema=_SCHEMA_V1, row_count=1
            )
        )
    )

    assert first.manifest.version == 1
    assert second.manifest.version == 2
    # next_version — консистентная подсказка следующего номера.
    assert catalog.next_version("fp") == 3


def test_compare_versions_no_schema_change_reports_epoch_and_rows() -> None:
    """Ветка compare_versions: epoch и счётчики без диффа схемы.

    Та же схема на разных epoch — ``epoch_changed`` истинно, дельта строк
    считается, списки колонок пусты.
    """
    older = _manifest(
        "ds_o", epoch_id="epc_1", version=1, schema=_SCHEMA_V1, row_count=10
    )
    newer = _manifest(
        "ds_n", epoch_id="epc_2", version=2, schema=_SCHEMA_V1, row_count=7
    )

    diff = compare_versions(older, newer)

    assert diff == VersionDiff(
        epoch_changed=True,
        row_count_delta=-3,
        added_columns=(),
        removed_columns=(),
    )


def test_compare_versions_same_epoch_reports_no_epoch_change() -> None:
    """Ветка compare_versions: тот же epoch — ``epoch_changed`` ложно."""
    older = _manifest(
        "ds_o", epoch_id="epc_1", version=1, schema=_SCHEMA_V1, row_count=3
    )
    newer = _manifest(
        "ds_n", epoch_id="epc_1", version=2, schema=_SCHEMA_V1, row_count=3
    )

    diff = compare_versions(older, newer)

    assert diff.epoch_changed is False
    assert diff.row_count_delta == 0


def test_compare_versions_rejects_foreign_selectors() -> None:
    """Ветка compare_versions: разные отпечатки селекторов → ValueError.

    Программная ошибка вызова (сравнимы только версии одного селектора) — не
    доменный отказ, а ``ValueError`` (закрытие minor ревью F1).
    """
    older = _manifest(
        "ds_o",
        epoch_id="epc_1",
        version=1,
        schema=_SCHEMA_V1,
        row_count=3,
        fingerprint="fp_one",
    )
    newer = _manifest(
        "ds_n",
        epoch_id="epc_2",
        version=1,
        schema=_SCHEMA_V1,
        row_count=3,
        fingerprint="fp_two",
    )

    with pytest.raises(ValueError, match="одного селектора"):
        compare_versions(older, newer)


def test_catalog_compare_versions_missing_version_raises() -> None:
    """Сравнение уровня каталога: запрошенной версии нет → ValueError.

    Каталог достаёт манифесты V1/V2 из своего скоупа; отсутствующая версия —
    программная ошибка вызова (нет такой версии селектора).
    """
    catalog = _catalog()
    catalog.register(
        _artifact(
            _manifest(
                "ds_a", epoch_id="epc_1", version=1, schema=_SCHEMA_V1, row_count=1
            )
        )
    )

    with pytest.raises(ValueError, match="версия"):
        catalog.compare_versions("fp", 1, 99)


def test_catalog_scope_isolated() -> None:
    """Каталог сравнивает только версии своего арендатора (скоуп из контекста)."""
    catalog = _catalog()
    assert catalog.scope == TenantScope.for_tenant("tenant_a")
