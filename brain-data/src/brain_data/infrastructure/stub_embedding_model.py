"""Детерминированный стаб-энкодер эмбеддингов (CH-012, задача 3.2).

Референс порта :class:`~brain_data.application.vectorization.EmbeddingModel` для
контрактных и durability-тестов (design.md решение 4). Реальные энкодеры
(``sentence-transformers`` и т. п.) — infrastructure-адаптеры за extra
``embeddings`` (INV-ML-001-дух: ядро brain-data их не импортирует). Стаб не тянет
ML-зависимостей: вектор выводится детерминированным хешом текста в координаты
малой фиксированной размерности.

Детерминизм (INV-DATA-006): при фиксированной ``model_version`` один и тот же
текст даёт один и тот же вектор (хеш стабилен в рамках версии стаба, соль —
``model_id``/``model_version``, не ``hash()`` процесса). Два прогона на одном
снапшоте с теми же версиями дают идентичные векторы и артефакт.
"""

from __future__ import annotations

import hashlib
import struct
from typing import TYPE_CHECKING

from brain_data.domain.vectorization import EmbeddingModelRef

if TYPE_CHECKING:
    from collections.abc import Sequence


class StubEmbeddingModel:
    """Детерминированный хеш→вектор энкодер малой размерности (референс тестов).

    Реализует порт ``EmbeddingModel``: объявляет свою ссылку (id + версия +
    размерность) и кодирует батч текстов. Вектор строится из SHA-256 хеша
    ``model_id | model_version | text`` — детерминирован и воспроизводим при
    фиксированных версиях (INV-DATA-006), без обращения к недетерминированному
    ``hash()`` процесса.
    """

    def __init__(
        self,
        *,
        model_id: str = "stub-embed",
        model_version: str = "v1",
        dimension: int = 8,
    ) -> None:
        """Принимает id/версию/размерность стаба явными зависимостями.

        Args:
            model_id: идентификатор модели (в провенансе каждой записи).
            model_version: версия модели (ключ воспроизводимости INV-DATA-006).
            dimension: размерность вектора (малая — для тестов).
        """
        self._ref = EmbeddingModelRef(
            model_id=model_id, model_version=model_version, dimension=dimension
        )

    @property
    def ref(self) -> EmbeddingModelRef:
        """Ссылка модели: id + версия + размерность (INV-DATA-005)."""
        return self._ref

    def embed(self, batch: Sequence[str]) -> tuple[tuple[float, ...], ...]:
        """Кодирует батч текстов в батч детерминированных векторов.

        Каждый текст → вектор ``ref.dimension`` координат из SHA-256 хеша,
        солёного ``model_id``/``model_version``: тот же текст при той же версии
        даёт тот же вектор (INV-DATA-006).

        Args:
            batch: тексты представлений строк.

        Returns:
            Кортеж векторов (каждый — кортеж ``ref.dimension`` float-координат).
        """
        return tuple(self._embed_one(text) for text in batch)

    def _embed_one(self, text: str) -> tuple[float, ...]:
        """Выводит один детерминированный вектор из текста (хеш → координаты).

        Хеш растягивается до нужного числа байт повторным SHA-256 с счётчиком
        блока; каждые 4 байта → один float в ``[0, 1)`` (стабильная кодировка
        ``struct``). Размерность точно равна ``ref.dimension``.
        """
        seed = f"{self._ref.model_id}\x1f{self._ref.model_version}\x1f{text}".encode()
        needed = self._ref.dimension * 4
        raw = bytearray()
        block = 0
        while len(raw) < needed:
            digest = hashlib.sha256(seed + struct.pack(">I", block)).digest()
            raw.extend(digest)
            block += 1
        coordinates = struct.unpack(f">{self._ref.dimension}I", bytes(raw[:needed]))
        scale = float(0xFFFFFFFF) + 1.0
        return tuple(value / scale for value in coordinates)


__all__ = ["StubEmbeddingModel"]
