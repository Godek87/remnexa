"""Семантический детектор изменений записи (CH-015, application).

§17 Data_Storage_Fabric: полная ревекторизация не выполняется без необходимости.
Для изменившейся записи (строка ``DataDelta`` + прежнее состояние проекции)
:class:`SemanticChangeDetector` решает, нужна ли перевекторизация, ПО СОСТАВУ
колонок (design.md решение 3): изменение колонок, входящих в представление
``schema_aware_row_embedding`` (реально попадающих в вектор после Policy/PII-
фильтра CH-012), — значимо; изменение только несемантических/отфильтрованных —
**skip**. Детектор консервативен: изменившаяся колонка, отсутствующая среди
известных колонок схемы, трактуется как значимая (ложный skip оставил бы
устаревший индекс — худший исход, чем лишний пересчёт). Near-duplicate по
расстоянию эмбеддингов — сознательно вне рамок (Out of Scope proposal).

Вход MVP — ``DataDelta`` как ЗНАЧЕНИЕ (CH-048 не реализован): детектор принимает
прежнее и новое состояние записи как отображения колонка → значение; живой CDC
(CH-048, волна 1b) позже подаёт тот же вход БЕЗ смены контракта. Прежнее
состояние поставляет ТОЛЬКО :class:`ProjectionRowState` (снимок последнего
применённого представления; рулинг fix-раунда 2, F1): fallback'а на исходный
Parquet-датасет в детекторном пути НЕТ — после первого инкремента исходный
снапшот ненадёжен по построению (для удалённой записи он «воскрешал» прежние
значения и давал ложный skip легитимного переввода). Правило: нет снимка →
изменение ЗНАЧИМО (консервативная перевекторизация; отсутствие prior state и
есть неоднозначность по букве спеки). Цена — холодный старт/рестарт процесса
перевекторизует каждую запись по разу: корректность > экономия.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

from brain_fabric.domain.fault import raise_fault

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from brain_fabric.domain.scope import TenantScope


@dataclass(frozen=True, slots=True)
class RowStateSnapshot:
    """Снимок последнего применённого состояния записи (+ его ключ порядка).

    ``row`` — значения записи, из которых построен её текущий вектор;
    ``source_epoch`` — epoch дельты, применившей это состояние: ключ
    доминирования для out-of-order-инкрементов (fix-раунд 2, F2 — тот же
    компаратор ``(epoch, source_version)`` CH-014, симметрично невоскрешению:
    инкремент со строго СТАРШИМ ключом не перезаписывает более новое состояние).
    """

    row: dict[str, object]
    source_epoch: str


class ProjectionRowState(Protocol):
    """Порт состояния ТЕКУЩЕЙ версии проекции по записям (fix-раунды 1–2, C1/F1).

    «Прежнее состояние проекции» для детектора — ПОСЛЕДНЕЕ применённое к записи
    представление (рулинг контроллера): снимок строки фиксируется при каждом
    применённом инкременте (после публикации версии — F3) и снимается при
    удалении. ЕДИНСТВЕННЫЙ источник prior state детекторного пути (F1):
    отсутствие снимка = неоднозначность → консервативная перевекторизация;
    fallback'а на исходный датасет нет. Детерминированно и под tenant-скоупом;
    эталон — ``InMemoryProjectionRowState`` (infrastructure). MVP-граница (F4):
    состояние per-process (in-memory); после рестарта снимков нет и каждая
    запись консервативно перевекторизуется по разу — корректность от
    долговечности состояния НЕ зависит, durable-адаптер — follow-up-оптимизация.
    """

    def record_row(
        self,
        scope: TenantScope | None,
        collection: str,
        primary_key: dict[str, str],
        row: dict[str, object],
        *,
        source_epoch: str,
    ) -> None:
        """Фиксирует снимок применённой строки и epoch её дельты (после publish)."""
        ...

    def forget_row(
        self,
        scope: TenantScope | None,
        collection: str,
        primary_key: dict[str, str],
    ) -> None:
        """Снимает состояние удалённой записи (последующий переввод — «новая»)."""
        ...

    def latest_row(
        self,
        scope: TenantScope | None,
        collection: str,
        primary_key: dict[str, str],
    ) -> RowStateSnapshot | None:
        """Возвращает снимок последнего применённого состояния либо ``None``."""
        ...


@dataclass(frozen=True, slots=True)
class ChangeDecision:
    """Решение детектора с объяснением (для аудита skip, задача 2.2).

    ``needs_revectorization`` — вердикт; ``changed_columns`` — какие колонки
    изменились; ``significant_columns`` / ``insignificant_columns`` — их
    классификация относительно состава ``schema_aware_row_embedding``;
    ``reason`` — человекочитаемое объяснение (почему значимо/незначимо).
    """

    needs_revectorization: bool
    changed_columns: tuple[str, ...]
    significant_columns: tuple[str, ...]
    insignificant_columns: tuple[str, ...]
    reason: str


class SemanticChangeDetector:
    """Детектор «Needs Revectorization?» §17: по составу векторизуемых колонок.

    Порт-форма: ``needs_revectorization(previous, changed_row) -> bool``
    (design.md «Форма»). ``semantic_columns`` — колонки, реально входящие в
    представление ``schema_aware_row_embedding`` ПОСЛЕ Policy/PII-фильтра CH-012
    (``prepare_transformation`` над решением политики); ``known_columns`` — все
    колонки схемы проекции. Изменившаяся колонка вне ``known_columns`` —
    неизвестная → консервативно значимая.
    """

    def __init__(
        self,
        *,
        semantic_columns: Sequence[str],
        known_columns: Sequence[str],
    ) -> None:
        """Принимает состав семантических и известных колонок явной зависимостью.

        Args:
            semantic_columns: колонки представления ``schema_aware_row_embedding``
                после Policy/PII-фильтра (допущенные к эмбеддингу).
            known_columns: все колонки схемы проекции (для распознавания
                неизвестной колонки — консервативный случай).
        """
        self._semantic = frozenset(semantic_columns)
        self._known = frozenset(known_columns) | self._semantic

    def needs_revectorization(
        self,
        previous: Mapping[str, object] | None,
        changed_row: Mapping[str, object],
    ) -> bool:
        """Отвечает, нужна ли перевекторизация записи (порт-форма design.md).

        Raises:
            FaultError: ``revectorization.detector_unresolved`` — пустая строка
                дельты (решать не по чему).
        """
        return self.explain(previous, changed_row).needs_revectorization

    def explain(
        self,
        previous: Mapping[str, object] | None,
        changed_row: Mapping[str, object],
    ) -> ChangeDecision:
        """Решает и объясняет: какие колонки изменились и почему (не)значимо.

        Прежнее состояние ``None`` — снимка записи в состоянии проекции нет
        (новая запись, удалённая запись или холодный старт): консервативно
        ревекторизуется — отсутствие prior state и есть неоднозначность
        (рулинг F1, fix-раунд 2). Нет изменившихся колонок —
        повтор/дубликат события: skip (пересчитывать нечего). Иначе значимость —
        по составу: семантическая или неизвестная колонка → перевекторизация;
        только несемантические → skip.

        Args:
            previous: прежние значения записи (колонка → значение) либо ``None``.
            changed_row: новое состояние записи из ``DataDelta`` (значение).

        Returns:
            :class:`ChangeDecision` с вердиктом и объяснением.

        Raises:
            FaultError: ``revectorization.detector_unresolved`` — пустая строка
                дельты: детектору не по чему решать (ни ключа, ни колонок);
                тихая трактовка «пропустить»/«пересчитать» запрещена.
        """
        if not changed_row:
            raise_fault(
                "revectorization.detector_unresolved",
                "детектор не может решить по пустой строке дельты: нет ни "
                "ключа, ни изменившихся колонок (§17 Needs Revectorization?)",
            )
        if previous is None:
            return ChangeDecision(
                needs_revectorization=True,
                changed_columns=tuple(sorted(changed_row)),
                significant_columns=tuple(sorted(changed_row)),
                insignificant_columns=(),
                reason=(
                    "снимка прежнего состояния записи нет (новая запись, "
                    "переввод после удаления или холодный старт) — "
                    "консервативная перевекторизация (рулинг F1)"
                ),
            )
        changed = tuple(
            sorted(
                column
                for column in set(previous) | set(changed_row)
                if previous.get(column) != changed_row.get(column)
            )
        )
        if not changed:
            return ChangeDecision(
                needs_revectorization=False,
                changed_columns=(),
                significant_columns=(),
                insignificant_columns=(),
                reason=(
                    "ни одна колонка не изменилась (повтор/дубликат события) — "
                    "перевекторизация не нужна"
                ),
            )
        significant = tuple(
            column
            for column in changed
            if column in self._semantic or column not in self._known
        )
        insignificant = tuple(column for column in changed if column not in significant)
        if significant:
            reason = (
                "изменились колонки представления schema_aware_row_embedding "
                f"(или неизвестные): {', '.join(significant)} — "
                "перевекторизация нужна"
            )
        else:
            reason = (
                "изменились только несемантические/отфильтрованные колонки: "
                f"{', '.join(insignificant)} — вектор записи не зависит от них "
                "(полная ревекторизация не выполняется без необходимости, §17)"
            )
        return ChangeDecision(
            needs_revectorization=bool(significant),
            changed_columns=changed,
            significant_columns=significant,
            insignificant_columns=insignificant,
            reason=reason,
        )


__all__ = [
    "ChangeDecision",
    "ProjectionRowState",
    "RowStateSnapshot",
    "SemanticChangeDetector",
]
