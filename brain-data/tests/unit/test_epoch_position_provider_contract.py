"""Контрактные тесты поставщиков позиций (2.2 CH-008, fix-раунд 1).

Виды позиций честные: файловый источник несёт ``file_version``, объектный —
``object_etag`` — позиции не маскируются под версии индексов или снапшоты
других систем (Important-1 ревью E2). Файловый поставщик проверяется на
реальном временном файле; MySQL/S3 — форма и вид без живого процесса
(инфраструктуры локально нет, как в ``test_connector_contract.py``).
"""

import hashlib
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from brain_fabric import BrainProvenance

if TYPE_CHECKING:
    from pathlib import Path

from brain_data import (
    FilePositionProvider,
    MySQLPositionProvider,
    PostgresPositionProvider,
    S3PositionProvider,
    SourceManifest,
)

T1 = datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC)


def _manifest(source_id: str, kind: str) -> SourceManifest:
    return SourceManifest(
        source_id=source_id,
        tenant_id="tenant_c",
        kind=kind,  # type: ignore[arg-type]
        mode="READ_ONLY",
        credential_ref="ref",
        provenance=BrainProvenance(
            source="registration",
            producer="brain-data",
            inputs=(source_id,),
            created_at=T1,
        ),
    )


def test_providers_declare_honest_kinds() -> None:
    """Каждый поставщик объявляет вид позиции своей системы (не чужой)."""
    assert PostgresPositionProvider().kind == "pg_lsn"
    assert MySQLPositionProvider().kind == "mysql_binlog"
    assert FilePositionProvider().kind == "file_version"
    assert S3PositionProvider().kind == "object_etag"


def test_file_position_is_deterministic_version(tmp_path: Path) -> None:
    """Файловая позиция — ``file_version`` со значением ``mtime_ns:sha256``.

    Версия детерминирована содержимым и mtime: при том же файле совпадает,
    точность ``exact``.
    """
    payload = b"order_id,customer\n1,acme\n"
    csv_path = tmp_path / "orders.csv"
    csv_path.write_bytes(payload)
    provider = FilePositionProvider()

    position = provider.position(_manifest("src_file", "file"), str(csv_path))

    assert position.kind == "file_version"
    assert position.accuracy == "exact"
    expected = f"{csv_path.stat().st_mtime_ns}:{hashlib.sha256(payload).hexdigest()}"
    assert position.value == expected

    # Детерминизм: повторное снятие того же файла даёт ту же версию.
    again = provider.position(_manifest("src_file", "file"), str(csv_path))
    assert again.value == position.value
