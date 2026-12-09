"""Тест 5.1 (частично) CH-013: единое наблюдаемое поведение контракта VectorBackend.

Scenario «Единое поведение контракта на трёх адаптерах» спеки
vector-backend-registry — часть в объёме W1: наблюдаемый контракт эталона
:class:`InMemoryVectorBackend` (upsert идемпотентен, ``search(q, k)`` возвращает
k хитов, ``count`` согласован с числом записей). Живой pgvector-паритет и bench-
адаптеры Qdrant/TurboVec — W2 (задача 5.1 «на трёх адаптерах»).

Дополнительно — статическая (mypy) проверка, что ``VectorBackend`` — надтип
``VectorWriter`` и что живой ``PgVectorBackend`` удовлетворяет ОБОИМ портам
одним классом (паттерн CH-011/012): совместимость доказывается аннотацией,
которую проверяет mypy в гейте (не рантаймом).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from _vector_backend_fixtures import make_record

from brain_data import (
    InMemoryVectorBackend,
    PgVectorBackend,
    VectorBackend,
    VectorWriter,
)

if TYPE_CHECKING:
    from brain_data import SearchHit

_COLLECTION = "orders_vec"


def _assert_static_supertype(backend: VectorBackend) -> VectorWriter:
    """Статически (mypy): ``VectorBackend`` присваивается ``VectorWriter``.

    Надтип-контракт (design.md решение 1): любой :class:`VectorBackend` — это
    и :class:`VectorWriter` (upsert-часть унаследована), без приведения. Служит
    доказательством надтипа в статической аннотации; исполняется и в рантайме
    как тождество.
    """
    writer: VectorWriter = backend
    return writer


def test_pgvector_backend_satisfies_both_ports_statically() -> None:
    """Живой ``PgVectorBackend`` удовлетворяет ``VectorWriter`` и ``VectorBackend``.

    Совместимость с ОБОИМИ портами — статически (mypy проверяет присваивания в
    гейте) и структурно (``isinstance`` по ``runtime_checkable`` Protocol): один
    класс несёт и upsert-часть CH-012, и query/lifecycle-часть CH-013.
    """
    backend: VectorBackend = PgVectorBackend("postgresql://localhost/none", None)
    writer: VectorWriter = backend  # надтип: без приведения
    assert isinstance(backend, VectorBackend)
    # writer используется как VectorWriter — статическая совместимость.
    assert callable(writer.upsert)


def test_in_memory_backend_observable_contract() -> None:
    """Scenario (W1-часть): единое наблюдаемое поведение контракта.

    WHEN набор векторов записан и опрошен через ``InMemoryVectorBackend`` — THEN
    upsert идемпотентен, ``search(q, k)`` возвращает k хитов, ``count`` согласован
    с числом записей.
    """
    backend = InMemoryVectorBackend(metric="cosine")
    writer = _assert_static_supertype(backend)  # надтип-контракт исполним

    batch = (
        make_record("a", (1.0, 0.0, 0.0, 0.0)),
        make_record("b", (0.0, 1.0, 0.0, 0.0)),
        make_record("c", (0.0, 0.0, 1.0, 0.0)),
    )
    writer.upsert(_COLLECTION, batch)
    # Идемпотентность upsert: повтор того же батча не удваивает счётчик.
    writer.upsert(_COLLECTION, batch)
    assert writer.count(_COLLECTION) == 3

    hits: tuple[SearchHit, ...] = backend.search(
        _COLLECTION, (1.0, 0.0, 0.0, 0.0), k=2, metric="cosine"
    )
    assert len(hits) == 2
    assert hits[0].backend_id == "a"
