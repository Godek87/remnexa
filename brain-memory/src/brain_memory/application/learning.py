"""Проверяемое обучение на исходах без доверия к самоподтверждению модели."""

from __future__ import annotations

from typing import TYPE_CHECKING

from brain_fabric.domain.fault import raise_fault

from brain_memory.domain.learning import Method, MethodChoice, Outcome, normalized

if TYPE_CHECKING:
    from brain_fabric.domain.context import BrainContext

    from brain_memory.application.learning_ports import ProjectionStore
    from brain_memory.application.ports import EvidenceVerifier


class ExperienceMemory:
    """Процедуры и обратная связь не заменяют source/permission boundary вызывающего."""

    def __init__(
        self, store: ProjectionStore, verifier: EvidenceVerifier, context: BrainContext
    ) -> None:
        """Принимает уже ограниченный namespace репозиторий."""
        self._store = store
        self._verifier = verifier
        self._context = context

    def propose(self, method: Method) -> None:
        """Сохраняет новую версию кандидата; прежний план не перезаписывается."""
        if method.previous is not None:
            previous = self._store.get(method.previous)
            if (
                not isinstance(previous, Method)
                or previous.identifier == method.identifier
            ):
                raise_fault("memory.invalid", "previous method unavailable")
        if self._verifier.verify(self._context, method.source) != "current":
            raise_fault("memory.denied", "method evidence unavailable")
        self._store.put(method)

    def outcome(self, outcome: Outcome) -> None:
        """Фиксирует проверенный вызывающим исход, без самоподтверждения LLM."""
        method = self._store.get(outcome.method_id)
        if not isinstance(method, Method):
            raise_fault("memory.invalid", "method unavailable")
        if not set(map(normalized, method.conditions)) <= set(
            map(normalized, outcome.conditions)
        ):
            raise_fault("memory.invalid", "outcome conditions do not match method")
        if self._verifier.verify(self._context, outcome.source) != "current":
            raise_fault("memory.denied", "outcome evidence unavailable")
        self._store.put(outcome)

    def choose(self, conditions: tuple[str, ...]) -> MethodChoice:
        """Не рекомендует метод, провалившийся в совпадающих условиях."""
        available = set(map(normalized, conditions))
        methods = self._store.page("method", limit=500)
        outcomes = tuple(
            o for o in self._store.page("outcome", limit=500) if isinstance(o, Outcome)
        )
        eligible: list[Method] = []
        blocked: list[str] = []
        evidence: list[Outcome] = []
        for item in methods:
            if (
                not isinstance(item, Method)
                or not set(map(normalized, item.conditions)) <= available
            ):
                continue
            matching = [
                o
                for o in outcomes
                if o.method_id == item.identifier
                and set(map(normalized, o.conditions)) <= available
            ]
            if self._verifier.verify(self._context, item.source) != "current" or any(
                self._verifier.verify(self._context, o.source) != "current"
                for o in matching
            ):
                blocked.append(item.identifier)
                continue
            evidence.extend(matching)
            if any(o.result == "failed" for o in matching):
                blocked.append(item.identifier)
            elif any(o.result == "passed" for o in matching):
                eligible.append(item)
        incomplete = len(methods) == 500 or len(outcomes) == 500
        # Нельзя продвигать метод, если неполный scan мог скрыть неудачный исход.
        return MethodChoice(
            eligible=() if incomplete else tuple(eligible),
            blocked_ids=tuple(blocked),
            evidence=tuple(evidence),
            incomplete=incomplete,
        )
