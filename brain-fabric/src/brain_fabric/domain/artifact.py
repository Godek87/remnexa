"""Артефакт с обязательным провенансом и результат разрешения lineage."""

from pydantic import BaseModel, ConfigDict, Field

from brain_fabric.domain.provenance import BrainProvenance


class Artifact(BaseModel):
    """Минимальный envelope артефакта: провенанс обязателен по конструкции."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    id: str = Field(min_length=1)
    kind: str = Field(min_length=1)
    provenance: BrainProvenance


class LineageResolution(BaseModel):
    """Результат обхода провенанса к источнику.

    ``complete`` истинно только если обход дошёл до источника и не встретил
    отсутствующих входов; разрыв цепочки помечается явно в ``missing``,
    а не маскируется пустым успехом.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    complete: bool
    chain: tuple[str, ...]
    source: str | None
    missing: tuple[str, ...] = ()
