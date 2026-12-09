"""Триггеры ревекторизации §18 Data_Storage_Fabric (CH-015, domain).

§18 требует: ВСЕ триггеры перевекторизации записываются. Девять триггеров —
закрытый перечень :data:`TriggerType`; каждый запуск ревекторизации несёт
``RevectorizationReason`` (application) с типом триггера из этого перечня.
Триггер вне перечня не конструируется (Literal принуждается pydantic на
``RevectorizationReason``), а реестр (application) отвергает его явно — не
трактует тихо как «без причины».
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal, get_args

if TYPE_CHECKING:
    from collections.abc import Sequence

# Разделитель компонентов идентичности записи (US — как _source_row_id CH-011).
_KEY_SEP = "\x1f"

type TriggerType = Literal[
    "source_record_changed",
    "chunking_strategy_changed",
    "embedding_model_changed",
    "embedding_model_version_changed",
    "semantic_schema_changed",
    "policy_changed",
    "vector_backend_changed",
    "historical_replay_requested",
    "point_in_time_requested",
]
"""Девять триггеров перевекторизации §18 (закрытый перечень).

``source_record_changed`` — изменение записи источника (инкремент через
семантический детектор); ``chunking_strategy_changed`` /
``embedding_model_changed`` / ``embedding_model_version_changed`` /
``semantic_schema_changed`` / ``policy_changed`` / ``vector_backend_changed`` —
смена пространства/состава представления (полный пересчёт, design.md решение 8;
``policy_changed`` — рулинг 3: консервативно full); ``historical_replay_requested``
/ ``point_in_time_requested`` — исторический реплей из прошлого epoch
(отдельная реплей-версия, §30 п.6–8).
"""

TRIGGER_TYPES: tuple[TriggerType, ...] = get_args(TriggerType.__value__)
"""Кортеж всех девяти триггеров §18 (источник истины перечня для реестра)."""


def revectorization_entity_id(
    pk_columns: Sequence[str], primary_key: dict[str, str]
) -> str:
    """Строит стабильную идентичность записи источника (единый формат CH-011).

    ЕДИНСТВЕННАЯ точка формата идентичности записи (fix-раунд 1, m6): пары
    ``name=value`` в порядке ключа схемы (или сортированных имён при отсутствии
    PK), разделённые US — тот же формат, что ``_source_row_id`` CH-011
    (``vector_projection`` делегирует сюда). Идентичность записи стабильна
    между версиями/эпохами (в отличие от ``vector_id`` CH-012, который несёт
    снапшот) — по ней ставится tombstone записи (авторитет доминирования
    процесса CH-015).
    """
    names = tuple(pk_columns) if pk_columns else tuple(sorted(primary_key))
    return _KEY_SEP.join(f"{name}={primary_key[name]}" for name in names)


__all__ = [
    "TRIGGER_TYPES",
    "TriggerType",
    "revectorization_entity_id",
]
