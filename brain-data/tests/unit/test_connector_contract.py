"""Контрактные тесты коннекторов (2.2 CH-007): форма порта на фейках/файлах.

Живой инфраструктуры для MySQL/S3 локально НЕТ — их контракт проверяется без
живого процесса: форма порта ``SourceConnector`` (structural), исход discovery
на общем построителе артефакта и guard optional-extra. Файловый коннектор
(CSV) проверяется на реальном временном файле — внешней инфраструктуры не
требует. Живые тесты MySQL/S3/XLSX — по доступности инфраструктуры.
"""

import importlib.util
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest

from brain_data import (
    FileConnector,
    MySQLConnector,
    PostgresConnector,
    S3Connector,
    SchemaArtifact,
    SourceConnector,
    SourceManifest,
)
from brain_data.domain.schema_artifact import ColumnInfo, TableSchema
from brain_data.infrastructure.mysql_connector import _build_artifact, _parse_dsn

if TYPE_CHECKING:
    from pathlib import Path

    from brain_data.domain.source import SourceType

T1 = datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC)


class FakeClock:
    def __init__(self, start: datetime) -> None:
        self.now_value = start

    def now(self) -> datetime:
        return self.now_value


def _manifest(source_id: str, kind: SourceType) -> SourceManifest:
    from brain_fabric import BrainProvenance

    return SourceManifest(
        source_id=source_id,
        tenant_id="tenant_c",
        kind=kind,
        mode="READ_ONLY",
        credential_ref="ref",
        provenance=BrainProvenance(
            source="registration",
            producer="brain-data",
            inputs=(source_id,),
            created_at=T1,
        ),
    )


def test_connectors_satisfy_port_shape() -> None:
    """Все адаптеры структурно реализуют порт ``SourceConnector`` (check+discover)."""
    clock = FakeClock(T1)
    connectors: list[SourceConnector] = [
        PostgresConnector(clock),
        MySQLConnector(clock),
        FileConnector(clock),
        S3Connector(clock),
    ]
    for connector in connectors:
        assert callable(connector.check)
        assert callable(connector.discover)


def test_file_connector_discovers_csv_headers(tmp_path: Path) -> None:
    """FileConnector: check доступности и discovery заголовков CSV как схемы."""
    csv_path = tmp_path / "orders.csv"
    csv_path.write_text("order_id,customer,amount\n1,acme,10\n", encoding="utf-8")
    connector = FileConnector(FakeClock(T1))
    manifest = _manifest("src_file", "file")

    assert connector.check(manifest, str(csv_path)) is True

    artifact = connector.discover(manifest, str(csv_path))
    assert isinstance(artifact, SchemaArtifact)
    assert artifact.source_id == "src_file"
    assert len(artifact.tables) == 1
    table = artifact.tables[0]
    assert table.name == "orders"
    assert [c.name for c in table.columns] == ["order_id", "customer", "amount"]
    assert artifact.provenance.source == "data-source:src_file"
    assert artifact.provenance.inputs == ("src_file",)
    assert artifact.provenance.created_at == T1


def test_file_connector_missing_file_raises() -> None:
    """FileConnector.check на отсутствующем файле поднимает ошибку (для health)."""
    connector = FileConnector(FakeClock(T1))
    with pytest.raises(FileNotFoundError):
        connector.check(_manifest("src_x", "file"), "/nope/absent.csv")


def test_mysql_build_artifact_shapes_schema() -> None:
    """MySQL discovery на фейковых строках каталога строит артефакт с ключами.

    Живой MySQL недоступен — проверяем чистый построитель артефакта на строках,
    как их вернул бы ``information_schema`` (таблицы/колонки/типы/PK).
    """
    columns_rows = [
        ("shop", "orders", "id", "int", "NO"),
        ("shop", "orders", "customer", "varchar", "YES"),
        ("information_schema", "TABLES", "TABLE_NAME", "varchar", "YES"),
    ]
    pk_rows = [("shop", "orders", "id")]
    artifact = _build_artifact("src_mysql", columns_rows, pk_rows, T1)

    assert [t.name for t in artifact.tables] == ["orders"]  # системная схема отсеяна
    table = artifact.tables[0]
    assert table.primary_key == ("id",)
    id_col = next(c for c in table.columns if c.name == "id")
    assert id_col.is_primary_key is True
    assert id_col.is_nullable is False


def test_mysql_parse_dsn_url_form() -> None:
    """MySQL DSN URL-формы разбирается в kwargs драйвера."""
    kwargs = _parse_dsn("mysql://u:p@db.local:3307/shop")
    assert kwargs == {
        "host": "db.local",
        "port": 3307,
        "user": "u",
        "password": "p",
        "database": "shop",
    }


def test_s3_connector_guards_missing_extra() -> None:
    """S3-коннектор без optional-extra ``s3`` поднимает понятный RuntimeError.

    Если extra ``s3`` (boto3) в окружении есть — guard-путь недостижим, тест
    пропускается (живой S3 всё равно недоступен локально).
    """
    if importlib.util.find_spec("boto3") is not None:
        pytest.skip("optional-extra 's3' установлен — guard-путь не проверяется")
    connector = S3Connector(FakeClock(T1))
    with pytest.raises(RuntimeError, match="optional-extra 's3'"):
        connector.check(_manifest("src_s3", "object_storage"), '{"bucket": "b"}')


def test_column_and_table_models_are_frozen() -> None:
    """Артефакт discovery иммутабелен: доменные модели frozen."""
    column = ColumnInfo(name="id", data_type="int", is_primary_key=True)
    table = TableSchema(name="orders", columns=(column,), primary_key=("id",))
    with pytest.raises(ValueError, match="frozen"):
        table.name = "other"
