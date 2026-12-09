"""In-memory референс порта VectorWriter: идемпотентный upsert (CH-012).

Референс семантики порта
:class:`~brain_data.application.vectorization.VectorWriter` для контрактных и
durability-тестов — эталон идемпотентности (upsert по ``vector_id``), на который
опирается возобновляемость ``DataRun``. Живой ``PgVectorWriter``
(PostgreSQL+pgvector) — задача 3.3 (следующий исполнитель); контракт тот же.
Повтор батча при возобновлении run безопасен: upsert по ключу не удваивает
вектор по значению.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence

    from brain_data.domain.vectorization import VectorRecord


class InMemoryVectorWriter:
    """In-memory хранилище векторов с идемпотентным upsert по ``vector_id``.

    Коллекция — словарь ``vector_id`` → :class:`VectorRecord`: повторная запись
    того же ключа перезаписывает запись тем же значением (идемпотентность —
    повтор батча при возобновлении ``DataRun`` не удваивает вектор). ``count``
    отражает число уникальных ``vector_id``.
    """

    def __init__(self) -> None:
        """Создаёт пустое хранилище коллекций."""
        self._collections: dict[str, dict[str, VectorRecord]] = {}
        self._indexed: set[str] = set()

    def upsert(self, collection: str, batch: Sequence[VectorRecord]) -> None:
        """Записывает (upsert) батч векторов идемпотентно по ``vector_id``.

        Args:
            collection: имя целевой коллекции.
            batch: записываемые векторы; повтор ``vector_id`` перезаписывает.
        """
        store = self._collections.setdefault(collection, {})
        for record in batch:
            store[record.vector_id] = record

    def build_index(self, collection: str) -> None:
        """Отмечает коллекцию проиндексированной (ANN-индекс MVP — no-op в памяти)."""
        self._indexed.add(collection)

    def count(self, collection: str) -> int:
        """Возвращает число уникальных векторов в коллекции."""
        return len(self._collections.get(collection, {}))

    def records(self, collection: str) -> tuple[VectorRecord, ...]:
        """Возвращает записи коллекции в порядке ``vector_id`` (детерминизм тестов)."""
        store = self._collections.get(collection, {})
        return tuple(store[key] for key in sorted(store))

    def is_indexed(self, collection: str) -> bool:
        """Отвечает, построен ли индекс коллекции."""
        return collection in self._indexed


__all__ = ["InMemoryVectorWriter"]
