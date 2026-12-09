"""Сравнение малых перенесённых правил с закреплёнными исходниками Hy."""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import itertools
import json
import math
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Protocol, cast

from brain_memory.domain.selection import activity_strength, source_allowed

if TYPE_CHECKING:
    from collections.abc import Sequence
    from types import ModuleType


class Filter(Protocol):
    """Проверяемая сигнатура импортируемой чистой функции."""

    def __call__(
        self,
        source: str,
        include_sources: Sequence[str],
        exclude_sources: Sequence[str],
    ) -> bool:
        """Фильтрует одну caller-source."""
        ...


class Strength(Protocol):
    """Граница численного алгоритма, не всего vendor SDK."""

    def __call__(self, node: object, *, now: datetime, tau: float) -> float:
        """Возвращает размерностно-независимый сигнал активности."""
        ...


def load(root: Path, relative: str) -> ModuleType:
    """Исполняет только заранее просмотренный файл с совпадающим SHA-256."""
    manifest = json.loads(Path(__file__).with_name("hy-source-pins.json").read_text())
    path = root / relative
    if hashlib.sha256(path.read_bytes()).hexdigest() != manifest["files"][relative]:
        raise ValueError("upstream source changed; review and repin before execution")
    spec = importlib.util.spec_from_file_location("hy_pinned_parity", path)
    if spec is None or spec.loader is None:
        raise ValueError("source cannot be loaded")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def compare(root: Path) -> dict[str, int]:
    """Сверяет нормальные входы; ужесточения проверяются отдельными unit tests."""
    original_filter = cast(
        "Filter", load(root, "hy_memory/utils/source_filter.py").source_allowed
    )
    original_strength = cast(
        "Strength",
        load(root, "hy_memory/pipelines/_retrieval/strength.py").compute_strength,
    )
    filters = [(), ("crm",), ("mixed",), ("crm", "docs"), ("DOCS",), ("",)]
    filter_count = 0
    for source, include, exclude in itertools.product(
        ["crm", "DOCS", "mixed", "", " docs "], filters, filters
    ):
        if source_allowed(source, include, exclude) != original_filter(
            source, include, exclude
        ):
            raise AssertionError("source-filter parity failed")
        filter_count += 1
    now = datetime(2026, 10, 16, tzinfo=UTC)
    strength_count = 0
    for count, days in itertools.product([0, 1, 5, 100], [0, 1, 180, 365]):
        last = now - timedelta(days=days)
        node = SimpleNamespace(
            access_count=count, last_accessed_at=last, gmt_created=last
        )
        expected = original_strength(node, now=now, tau=180)
        actual = activity_strength(accesses=count, last_used=last, now=now)
        if not math.isclose(expected, actual, rel_tol=1e-12, abs_tol=1e-12):
            raise AssertionError("activity-strength parity failed")
        strength_count += 1
    return {
        "source_filter_cases": filter_count,
        "strength_cases": strength_count,
        "failed": 0,
    }


def main() -> None:
    """Печатает воспроизводимый счётчик сравнений; не измеряет качество recall."""
    parser = argparse.ArgumentParser()
    parser.add_argument("source", type=Path)
    args = parser.parse_args()
    print(json.dumps(compare(args.source), sort_keys=True))


if __name__ == "__main__":
    main()
