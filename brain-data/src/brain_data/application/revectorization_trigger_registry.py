"""Реестр триггеров ревекторизации §18 (CH-015, application).

Единственная точка истины о девяти триггерах перевекторизации §18
Data_Storage_Fabric и их режимах исполнения (design.md решения 4, 8; рулинг 3):
``source_record_changed`` идёт через семантический детектор инкрементом;
триггеры смены модели/чанкера/бэкенда/схемы/политики — полный пересчёт над
текущим снапшотом новой версией; реплей-триггеры — отдельная реплей-версия из
прошлого epoch. Чужой триггер отвергается ЯВНО (не трактуется тихо как «без
причины» — Scenario «Каждый из девяти триггеров §18 разрешается реестром»).
"""

from typing import TYPE_CHECKING

from brain_data.domain.revectorization import TRIGGER_TYPES, TriggerType

if TYPE_CHECKING:
    from brain_data.application.revectorization_reason import RevectorizationMode

# Триггеры, меняющие эмбеддинг-пространство или состав представления, — полный
# пересчёт над текущим снапшотом (design.md решение 8; policy_changed — рулинг 3:
# консервативно full, оптимизация «только затронутые записи» — не MVP).
FULL_REBUILD_TRIGGERS: frozenset[TriggerType] = frozenset(
    {
        "chunking_strategy_changed",
        "embedding_model_changed",
        "embedding_model_version_changed",
        "semantic_schema_changed",
        "policy_changed",
        "vector_backend_changed",
    }
)

# Исторические триггеры — реплей из прошлого epoch отдельной версией (§30 п.6–8).
REPLAY_TRIGGERS: frozenset[TriggerType] = frozenset(
    {"historical_replay_requested", "point_in_time_requested"}
)


class RevectorizationTriggerRegistry:
    """Реестр девяти триггеров §18: разрешение имени и режима исполнения.

    Перечень закрыт (:data:`TRIGGER_TYPES` — источник истины домена): реестр не
    расширяется в рантайме, «регистрация» чужого триггера невозможна — §18
    перечисляет триггеры исчерпывающе. Разрешение чужого имени — ошибка
    программирования вызывающего (не доменный отказ границы): перечень
    статически закрыт Literal-типом, обойти его можно только строкой мимо
    типизации.
    """

    def registered(self) -> tuple[TriggerType, ...]:
        """Возвращает все девять триггеров §18 в порядке перечня."""
        return TRIGGER_TYPES

    def resolve(self, trigger: str) -> TriggerType:
        """Разрешает имя триггера в :data:`TriggerType` или отвергает чужое.

        Отказ ЯВНЫЙ — чужой триггер не трактуется тихо как «без причины»
        (Scenario 6.4): сообщение перечисляет девять допустимых.

        Args:
            trigger: имя триггера перевекторизации.

        Returns:
            Значение :data:`TriggerType` из перечня §18.

        Raises:
            ValueError: триггер не входит в перечень §18 — ошибка
                программирования вызывающего (перечень закрыт Literal-типом).
        """
        if trigger not in TRIGGER_TYPES:
            registered = ", ".join(TRIGGER_TYPES)
            msg = (
                f"триггер перевекторизации не входит в перечень §18: "
                f"{trigger!r}; допустимые: {registered}"
            )
            raise ValueError(msg)
        return trigger

    def mode_for(self, trigger: TriggerType) -> RevectorizationMode:
        """Возвращает режим исполнения триггера (design.md решения 3, 7, 8).

        ``source_record_changed`` → ``incremental`` (через детектор); триггеры
        смены модели/чанкера/бэкенда/схемы/политики → ``full``; исторические →
        ``replay``.
        """
        if trigger in FULL_REBUILD_TRIGGERS:
            return "full"
        if trigger in REPLAY_TRIGGERS:
            return "replay"
        return "incremental"


__all__ = [
    "FULL_REBUILD_TRIGGERS",
    "REPLAY_TRIGGERS",
    "RevectorizationTriggerRegistry",
]
