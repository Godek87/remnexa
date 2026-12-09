"""BrainProvenance — происхождение любого артефакта (capability brain-provenance).

Обобщение INV-DATA-001: ни один артефакт не создаётся без провенанса.
Источник истины схемы: ``brain-core/contracts/fabric/brain-provenance.schema.json``.
"""

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field


class ProvenanceVersions(BaseModel):
    """Версии, при которых произведён артефакт (заполняются по применимости)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    model: str | None = None
    architecture_version: str | None = None
    data_version: str | None = None
    storage_version: str | None = None


class BrainProvenance(BaseModel):
    """Происхождение артефакта: откуда, кем, из чего и при каких версиях.

    Инварианты:
        * ``source`` и ``producer`` непусты;
        * ``inputs`` перечисляет идентификаторы входных артефактов — по ним
          происхождение разрешимо к источнику;
        * ``degraded_capabilities`` перечисляет capability, работавшие не в
          основном режиме (CH-006): результат из деградированного режима виден
          из провенанса, а не из побочных каналов; пусто — нормальный режим.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    source: str = Field(min_length=1)
    producer: str = Field(min_length=1)
    inputs: tuple[str, ...] = ()
    versions: ProvenanceVersions = ProvenanceVersions()
    created_at: AwareDatetime
    degraded_capabilities: tuple[str, ...] = ()
