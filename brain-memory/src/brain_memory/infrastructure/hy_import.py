"""Явная адаптация экспортированных Hy MemoryNode, без импорта vendor SDK."""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING, Literal

from brain_fabric.domain.fault import raise_fault
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from brain_memory.domain.models import MemoryDraft, MemoryKind

if TYPE_CHECKING:
    from brain_memory.domain.models import EvidenceRef, MemoryNamespace


class HyNode(BaseModel):
    """Читаемый поднабор экспорта Hy 2.0.1; authority-поля не импортируются."""

    model_config = ConfigDict(frozen=True, extra="ignore")
    node_id: str = Field(min_length=1, max_length=256)
    user_id: str = Field(min_length=1)
    workspace_id: str | None = None
    layer: Literal["l0_basic_info", "l1_raw", "l2_fact", "l3_summary", "l7_intention"]
    status: Literal["active"] = "active"
    source_type: Literal["explicit", "inferred", "composite"] = "explicit"
    content: str = Field(min_length=1, max_length=20000)
    valid_from: AwareDatetime
    valid_until: AwareDatetime | None = None
    supersedes: tuple[str, ...] = ()


_KINDS: dict[str, MemoryKind] = {
    "l0_basic_info": "profile",
    "l1_raw": "raw",
    "l2_fact": "fact",
    "l3_summary": "summary",
    "l7_intention": "intention",
}


def imported_id(namespace: MemoryNamespace, upstream_id: str) -> str:
    """Создаёт детерминированный scoped ID; не доверяет upstream tenant."""
    digest = hashlib.sha256(f"{namespace.key}:{upstream_id}".encode()).hexdigest()
    return f"hy-{digest}"


def import_node(
    node: HyNode,
    namespace: MemoryNamespace,
    *,
    topic: str,
    source: EvidenceRef,
    supporting_ids: tuple[str, ...] = (),
) -> MemoryDraft:
    """Готовит draft; новые права и время знания назначает MemoryService.

    Args:
        node: Экспорт с явным valid_from.
            Неоднозначные старые timestamps не угадываются.
        namespace: Доверенный scope целевого клиента.
        topic: Проверенный предмет; сходство фраз не даёт права перезаписи.
        source: Точная ссылка на импортируемое доказательство.
        supporting_ids: Явно разрешённые Brain IDs для inferred/summary.
    """
    if node.user_id != namespace.owner or (
        node.workspace_id is not None and node.workspace_id != namespace.workspace
    ):
        raise_fault("memory.denied", "экспорт принадлежит другой области")
    inferred = node.source_type != "explicit" or node.layer == "l3_summary"
    return MemoryDraft(
        id=imported_id(namespace, node.node_id),
        topic=topic,
        content=node.content,
        kind=_KINDS[node.layer],
        evidence_kind="inferred" if inferred else "reported",
        sources=(source,),
        supporting_ids=supporting_ids,
        supersedes=tuple(
            imported_id(namespace, identifier) for identifier in node.supersedes
        ),
        valid_from=node.valid_from,
        valid_until=node.valid_until,
    )
