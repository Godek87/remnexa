"""Контракты здоровья capability (capability brain-capability-health, CH-006).

Отказ органа не роняет тело: каждый runtime регистрирует свои capability и
публикует их состояние (``HEALTHY`` / ``DEGRADED`` / ``UNAVAILABLE``);
недоступная capability разрешается в альтернативу по объявленной
fallback-цепочке, а результат несёт пометку деградации. Здесь — чистые
доменные контракты без инфраструктурных зависимостей; реестр, heartbeat и
резолвер живут в application-слое (``application/health_registry.py``).
"""

from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

type BrainHealth = Literal["HEALTHY", "DEGRADED", "UNAVAILABLE"]


class BrainCapability(BaseModel):
    """Объявление capability: имя, владелец-runtime, fallback-цепочка.

    Инварианты:
        * ``name`` и ``owner`` непусты — безымянная или бесхозная capability
          не регистрируется;
        * ``fallback_chain`` — упорядоченный список имён альтернатив (первая
          живая выигрывает); пусто — альтернатив нет, недоступность фатальна
          для обращения к этой capability.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str = Field(min_length=1)
    owner: str = Field(min_length=1)
    fallback_chain: tuple[str, ...] = ()


class CapabilityStatus(BaseModel):
    """Снимок состояния capability в реестре: здоровье и последний heartbeat.

    Инварианты:
        * ``last_heartbeat`` — момент последнего подтверждения жизни; по нему и
          порогу реестр решает, просрочен ли heartbeat (решение принимает
          инжектированный ``Clock``, не сам снимок);
        * снимок иммутабелен — переход состояния порождает новую копию.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str = Field(min_length=1)
    health: BrainHealth
    last_heartbeat: AwareDatetime


class ResolvedCapability(BaseModel):
    """Итог резолюции: кто исполнит операцию и в каком режиме.

    Инварианты:
        * ``name`` — имя capability-исполнителя (основной или fallback);
        * ``degraded_from`` заполнено ⇔ резолюция ушла на альтернативу: несёт
          имя недоступной основной capability; ``None`` — нормальный режим.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str = Field(min_length=1)
    degraded_from: str | None = None
