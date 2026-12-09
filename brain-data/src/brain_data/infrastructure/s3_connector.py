"""Коннектор S3-совместимого хранилища: check и discovery (infrastructure, CH-007).

Адаптер порта :class:`~brain_data.application.connector.SourceConnector` для
S3-совместимого объектного хранилища. SDK ``boto3`` — optional-extra ``s3``
(pyproject): в core не тянется, импортируется лениво за guard'ом. Секрет
коннектора — JSON-конфиг доступа (endpoint/ключи/bucket) из ``SecretStore``;
передаётся аргументом каждого вызова, не хранится.

Объектное хранилище схемы в реляционном смысле не имеет: discovery перечисляет
объекты bucket'а как «таблицы» (namespace = bucket, имя = ключ объекта), колонок
и ключей нет. Живой S3 локально недоступен — интеграционного теста здесь нет;
контракт проверяется на фейке. Живой тест — по доступности инфраструктуры.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

from brain_fabric.domain.provenance import BrainProvenance

from brain_data.domain.schema_artifact import SchemaArtifact, TableSchema

if TYPE_CHECKING:
    from datetime import datetime
    from typing import Protocol

    from brain_data.domain.source import SourceManifest

    class _Clock(Protocol):
        """Порт часов: момент снятия схемы."""

        def now(self) -> datetime:
            """Возвращает текущий момент (aware UTC)."""
            ...


def _load_client(config: dict[str, Any]) -> Any:  # noqa: ANN401 — тип клиента известен лишь с extra
    """Лениво строит клиента S3 через ``boto3`` (optional-extra ``s3``).

    Raises:
        RuntimeError: extra ``s3`` не установлен (``boto3`` отсутствует).
    """
    try:
        import boto3
    except ImportError as exc:  # pragma: no cover — путь без extra
        msg = "коннектор S3 требует optional-extra 's3' (boto3)"
        raise RuntimeError(msg) from exc
    return boto3.client(
        "s3",
        endpoint_url=config.get("endpoint_url"),
        aws_access_key_id=config.get("access_key_id"),
        aws_secret_access_key=config.get("secret_access_key"),
        region_name=config.get("region"),
    )


class S3Connector:
    """Адаптер S3-совместимого хранилища: connect-check и перечисление объектов.

    SDK импортируется лениво (см. :func:`_load_client`) — ядро реестра от него не
    зависит. Секрет (JSON-конфиг) передаётся аргументом каждого вызова.
    """

    def __init__(self, clock: _Clock) -> None:
        """Принимает часы явной зависимостью (момент снятия схемы)."""
        self._clock = clock

    def check(self, manifest: SourceManifest, secret: str) -> bool:
        """Проверяет доступ к bucket'у (``head_bucket``).

        Returns:
            ``True`` при доступном bucket'е.

        Raises:
            Exception: ошибка доступа/аутентификации клиента — не глотается.
        """
        config = json.loads(secret)
        client = _load_client(config)
        client.head_bucket(Bucket=config["bucket"])
        return True

    def discover(self, manifest: SourceManifest, secret: str) -> SchemaArtifact:
        """Перечисляет объекты bucket'а как «таблицы» артефакта.

        Returns:
            :class:`SchemaArtifact` с ``BrainProvenance``; каждая таблица —
            объект хранилища (namespace = bucket), колонок нет.

        Raises:
            Exception: ошибка доступа или перечисления.
        """
        config = json.loads(secret)
        bucket = config["bucket"]
        client = _load_client(config)
        response = client.list_objects_v2(
            Bucket=bucket, Prefix=config.get("prefix", "")
        )
        tables = tuple(
            TableSchema(name=obj["Key"], namespace=bucket)
            for obj in response.get("Contents", [])
        )
        return SchemaArtifact(
            source_id=manifest.source_id,
            tables=tables,
            provenance=BrainProvenance(
                source=f"data-source:{manifest.source_id}",
                producer="brain-data",
                inputs=(manifest.source_id,),
                created_at=self._clock.now(),
            ),
        )


__all__ = ["S3Connector"]
