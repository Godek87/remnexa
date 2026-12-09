"""BrainContext — сквозной контекст Brain Fabric (capability brain-context).

Контекст создаётся на входной границе системы и наследуется по всей причинной
цепочке; внутри системы он никогда не создаётся «с нуля».
Источник истины схемы: ``brain-core/contracts/fabric/brain-context.schema.json``.
"""

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field


class BrainContext(BaseModel):
    """Сквозной контекст запроса/события/команды.

    Инварианты:
        * ``tenant_id`` непуст — контекст без арендатора невалиден;
        * ``trace_id`` — 32 hex-символа, совместим с W3C traceparent;
        * контекст иммутабелен — наследование через ``derive_context``.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    tenant_id: str = Field(min_length=1)
    organization_id: str | None = None
    domain_id: str | None = None
    environment_id: str | None = None

    operation_id: str = Field(min_length=1)
    run_id: str | None = None
    case_id: str | None = None

    trace_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    causation_id: str | None = None
    correlation_id: str | None = None

    enterprise_epoch: str | None = None
    event_time: AwareDatetime | None = None
    knowledge_time: AwareDatetime | None = None

    actor: str = Field(min_length=1)
    permissions: tuple[str, ...] = ()
    policy_context: dict[str, object] | None = None

    memory_context: dict[str, object] | None = None
    world_context: dict[str, object] | None = None

    model_context: dict[str, object] | None = None
    architecture_version: str | None = None

    data_version: str | None = None
    storage_version: str | None = None
