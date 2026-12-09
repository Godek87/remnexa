"""Референс-хранилище артефактов: провенанс принуждается на слое записи.

Обобщение INV-DATA-001: запись артефакта без ``BrainProvenance`` отвергается
до сохранения, а не проверяется постфактум. Реализация in-memory — референс
для будущих адаптеров (БД, объектный сторедж) и для контрактных тестов.
"""

from typing import TYPE_CHECKING

from brain_fabric.domain.artifact import Artifact, LineageResolution
from brain_fabric.domain.fault import raise_fault

if TYPE_CHECKING:
    from brain_fabric.domain.provenance import BrainProvenance


class InMemoryArtifactStore:
    """In-memory хранилище артефактов с обязательным провенансом."""

    def __init__(self) -> None:
        """Создаёт пустое хранилище."""
        self._artifacts: dict[str, Artifact] = {}

    def write(
        self,
        *,
        artifact_id: str,
        kind: str,
        provenance: BrainProvenance | None,
    ) -> Artifact:
        """Записывает артефакт; без провенанса запись отвергается.

        Raises:
            FaultError: ``provenance.missing`` — провенанс не передан;
                артефакт не сохраняется.
        """
        if provenance is None:
            raise_fault(
                "provenance.missing",
                f"артефакт {artifact_id!r} без BrainProvenance отвергнут",
            )
        artifact = Artifact(id=artifact_id, kind=kind, provenance=provenance)
        self._artifacts[artifact_id] = artifact
        return artifact

    def get(self, artifact_id: str) -> Artifact | None:
        """Возвращает артефакт по идентификатору, если он существует."""
        return self._artifacts.get(artifact_id)

    def resolve_to_source(self, artifact_id: str) -> LineageResolution:
        """Разрешает происхождение артефакта обходом ``provenance.inputs``.

        Возвращает цепочку в порядке обхода и источник терминального артефакта
        (без входов). Отсутствующие входы перечисляются в ``missing`` —
        разрыв цепочки помечается явно, а не маскируется пустым успехом.
        """
        chain: list[str] = []
        missing: list[str] = []
        source: str | None = None
        queue: list[str] = [artifact_id]
        visited: set[str] = set()
        while queue:
            current = queue.pop(0)
            if current in visited:
                continue
            visited.add(current)
            artifact = self._artifacts.get(current)
            if artifact is None:
                missing.append(current)
                continue
            chain.append(current)
            if artifact.provenance.inputs:
                queue.extend(artifact.provenance.inputs)
            else:
                source = artifact.provenance.source
        return LineageResolution(
            complete=not missing and source is not None,
            chain=tuple(chain),
            source=source,
            missing=tuple(missing),
        )
