"""Тест fix-раунда 1 CH-015 (M1): net-семантика дельты — rows ∩ deleted запрещено.

Рулинг контроллера: дельта несёт ИТОГ транзакции источника; запись, удалённая и
перевведённая в одной транзакции, — изменённая строка (``rows``), не
``deleted``. Пересечение отвергается конструктором ``DataDelta``
(validation-first) — иначе при равенстве ключей доминирования tombstone молча
делал бы легитимную запись невидимой.
"""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from brain_data import DataDelta


def test_delta_constructor_rejects_rows_deleted_overlap() -> None:
    """Fix M1: конструктор DataDelta отвергает ключ и в rows, и в deleted.

    WHEN дельта строится с записью, чей первичный ключ есть и в ``rows``, и в
    ``deleted`` — THEN конструктор отвергает её (net-семантика: итог транзакции,
    не последовательность операций) — AND дельты без пересечения (только rows,
    только deleted, разные ключи) конструируются как прежде (аддитивность).
    """
    row = {"order_id": 2, "customer": "bob", "note": "re-added"}

    with pytest.raises(ValidationError, match="net-семантика"):
        DataDelta(
            source_epoch="epc_2",
            rows=(row,),
            deleted=({"order_id": "2"},),
        )

    # Без пересечения — конструируется: удалили одну запись, изменили другую.
    delta = DataDelta(
        source_epoch="epc_2",
        rows=(row,),
        deleted=({"order_id": "3"},),
    )
    assert delta.rows == (row,)
    assert delta.deleted == ({"order_id": "3"},)

    # Прежние формы аддитивно не тронуты: только rows / только deleted.
    assert DataDelta(source_epoch="epc_2", rows=(row,)).deleted == ()
    assert DataDelta(source_epoch="epc_2", deleted=({"order_id": "2"},)).rows == ()
