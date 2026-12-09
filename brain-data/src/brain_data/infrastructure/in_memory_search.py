"""In-memory эталоны портов семантического поиска (CH-014, infrastructure).

Референсы наблюдаемой семантики портов :mod:`search_service` для юнит-тестов
(живые эталоны — ``PgLexicalSearchProvider`` / ``ProvenanceSourceResolver``):

* :class:`InMemoryPublishedIndexPointer` — указатель видимой/реплей-версии
  (единый согласованный коммит, решение 7): частично записанная версия не
  наблюдаема, пока не объявлена published; исторический поиск читает отдельную
  реплей-версию эпохи;
* :class:`InMemoryTombstoneRegistry` — видимость удаления с компаратором
  доминирования из рулинга (решение 8): ``(epoch_id, source_version)``
  лексикографически, при равенстве tombstone доминирует — поздний/out-of-order
  CDC не воскрешает удалённое;
* :class:`InMemoryAllowedEntityResolver` — множество разрешённых subject'у
  ``entity_id`` (pre-read, решение 3): пустое множество → пустой результат;
* :class:`ModelRegistryQueryEmbedder` — эмбеддинг запроса моделью версии индекса
  через реестр моделей CH-012 (решение 2): несовпадение модели →
  ``search.query_model_mismatch``.

Все скоуплены арендатором (ключ включает ``tenant_id``) — чужой арендатор не
видит чужих указателей/tombstone'ов/allow-листов (паттерн in-memory эталонов
CH-002).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from brain_fabric.domain.fault import FaultError, raise_fault
from brain_fabric.infrastructure.scoped_store import require_scope

from brain_data.application.vector_backend import SearchHit

if TYPE_CHECKING:
    from collections.abc import Sequence

    from brain_fabric.domain.scope import TenantScope

    from brain_data.application.index_version import IndexVersion
    from brain_data.application.vectorization import EmbeddingModelRegistry
    from brain_data.domain.vectorization import EmbeddingModelRef, VectorSourceVersion


def tombstone_dominates(
    tombstone_epoch: str,
    tombstone_version: VectorSourceVersion,
    insert_epoch: str,
    insert_version: VectorSourceVersion,
) -> bool:
    """Доминирует ли tombstone над (поздней) вставкой по компаратору рулинга.

    Компаратор (рулинг контроллера 2026-09-06): ключ доминирования —
    ``(epoch_id, source_version)`` лексикографически; при РАВЕНСТВЕ ключа
    **tombstone доминирует**. Так поздний/повторный/out-of-order CDC по уже
    удалённой записи не воскрешает её: вставка «побеждает» tombstone только
    строго БОЛЬШИМ ключом. ``source_version`` сравнивается как кортеж
    ``(snapshot_id, lsn или "")`` — детерминированный полный порядок.

    Args:
        tombstone_epoch: epoch удаления (tombstone).
        tombstone_version: версия источника, на которой поставлен tombstone.
        insert_epoch: epoch (поздней) вставки.
        insert_version: версия источника вставки.

    Returns:
        ``True`` — tombstone доминирует (запись НЕ видна); ``False`` — вставка
        строго новее tombstone (запись воскрешена легитимно).
    """
    tombstone_key = (tombstone_epoch, _version_key(tombstone_version))
    insert_key = (insert_epoch, _version_key(insert_version))
    # Вставка побеждает только строго большим ключом; при равенстве и при
    # меньшем ключе доминирует tombstone (равенство → tombstone, рулинг).
    return not insert_key > tombstone_key


def _version_key(version: VectorSourceVersion) -> tuple[str, str]:
    """Полный порядок версии источника: кортеж ``(snapshot_id, lsn или "")``."""
    return (version.snapshot_id, version.lsn or "")


class InMemoryPublishedIndexPointer:
    """Эталон указателя видимой/реплей-версии индекса (решение 7, 9).

    Видимая версия публикуется атомарно (:meth:`publish`) — до публикации
    читатель видит прежнюю целостную версию (частично записанная не наблюдаема).
    Реплей-версии эпохи регистрируются заранее (:meth:`register_replay`) —
    исторический поиск читает предзаписанную версию (рулинг: тест на
    предзаписанных двух версиях). Скоуплен арендатором.
    """

    def __init__(self) -> None:
        """Создаёт пустой указатель (нет опубликованной версии до publish)."""
        self._visible: dict[str, IndexVersion] = {}
        # (tenant, epoch_id) -> реплей-версия эпохи (предзаписанная).
        self._replays: dict[tuple[str, str], IndexVersion] = {}

    def publish(self, scope: TenantScope | None, version: IndexVersion) -> None:
        """Атомарно объявляет ``version`` видимой версией индекса скоупа."""
        checked = require_scope(scope)
        self._visible[checked.tenant_id] = version

    def register_replay(
        self, scope: TenantScope | None, epoch_id: str, version: IndexVersion
    ) -> None:
        """Регистрирует предзаписанную реплей-версию индекса эпохи ``epoch_id``."""
        checked = require_scope(scope)
        self._replays[(checked.tenant_id, epoch_id)] = version

    def visible(self, scope: TenantScope | None) -> IndexVersion:
        """Возвращает видимую версию индекса скоупа.

        Raises:
            FaultError: ``search.provider_unavailable`` — нет видимой версии
                индекса (ни одна версия не опубликована — исполнять поиск не
                над чем; частично записанный индекс не наблюдаем, решение 7).
        """
        checked = require_scope(scope)
        version = self._visible.get(checked.tenant_id)
        if version is None:
            raise_fault(
                "search.provider_unavailable",
                "нет видимой версии индекса — ни одна версия не опубликована; "
                "частично записанный индекс не наблюдаем поиском (решение 7)",
            )
        return version

    def replay(self, scope: TenantScope | None, epoch_id: str) -> IndexVersion:
        """Возвращает реплей-версию индекса эпохи ``epoch_id``.

        Raises:
            FaultError: ``search.epoch_unresolved`` — для эпохи нет реплей-версии.
        """
        checked = require_scope(scope)
        version = self._replays.get((checked.tenant_id, epoch_id))
        if version is None:
            raise_fault(
                "search.epoch_unresolved",
                f"для эпохи {epoch_id!r} нет реплей-версии индекса "
                "(материализация реплея — CH-015)",
            )
        return version


class _Tombstone:
    """Внутренняя запись tombstone: epoch и версия источника удаления."""

    __slots__ = ("epoch", "version")

    def __init__(self, epoch: str, version: VectorSourceVersion) -> None:
        """Сохраняет epoch и версию источника удаления."""
        self.epoch = epoch
        self.version = version


class InMemoryTombstoneRegistry:
    """Эталон видимости удаления: tombstone доминирует по компаратору рулинга.

    Удаление (:meth:`tombstone`) исключает entity из видимости немедленно.
    Видимость (:meth:`is_visible`) сверяет версию попадания с tombstone по
    :func:`tombstone_dominates`: поздний/out-of-order CDC не воскрешает
    удалённое. Скоуплен арендатором.
    """

    def __init__(self) -> None:
        """Создаёт пустой реестр tombstone'ов."""
        # (tenant, collection, entity_id) -> tombstone.
        self._tombstones: dict[tuple[str, str, str], _Tombstone] = {}

    def tombstone(
        self,
        scope: TenantScope | None,
        collection: str,
        entity_id: str,
        source_version: VectorSourceVersion,
        *,
        epoch: str,
    ) -> None:
        """Ставит tombstone на entity версии ``source_version`` в эпоху ``epoch``."""
        checked = require_scope(scope)
        key = (checked.tenant_id, collection, entity_id)
        self._tombstones[key] = _Tombstone(epoch, source_version)

    def is_visible(
        self,
        scope: TenantScope | None,
        collection: str,
        entity_id: str,
        source_version: VectorSourceVersion,
    ) -> bool:
        """Видима ли entity версии ``source_version`` (не перекрыта tombstone).

        Отсутствие tombstone → видима. Иначе — версия видима только если вставка
        строго новее tombstone по компаратору рулинга (иначе tombstone
        доминирует; поздний/out-of-order CDC не воскрешает).
        """
        checked = require_scope(scope)
        tomb = self._tombstones.get((checked.tenant_id, collection, entity_id))
        if tomb is None:
            return True
        # epoch попадания = epoch версии источника (snapshot_id) — при отсутствии
        # отдельного epoch попадания версия сама несёт момент источника.
        insert_epoch = source_version.snapshot_id
        return not tombstone_dominates(
            tomb.epoch, tomb.version, insert_epoch, source_version
        )


class InMemoryAllowedEntityResolver:
    """Эталон множества разрешённых subject'у ``entity_id`` (pre-read, решение 3).

    Явный allow-лист ``(tenant, subject, collection) -> {entity_id}``; пустое или
    отсутствующее множество → пустой результат (subject без прав видит «ничего»,
    не ошибку). Отзыв прав — :meth:`revoke` (исторический поиск обязан его
    учитывать: права ТЕКУЩИЕ). Скоуплен арендатором.
    """

    def __init__(self) -> None:
        """Создаёт пустой резолвер allow-листов."""
        self._allowed: dict[tuple[str, str, str], set[str]] = {}

    def grant(
        self,
        scope: TenantScope | None,
        subject: str,
        collection: str,
        entity_ids: frozenset[str],
    ) -> None:
        """Выдаёт subject'у права на ``entity_ids`` в коллекции скоупа."""
        checked = require_scope(scope)
        key = (checked.tenant_id, subject, collection)
        self._allowed.setdefault(key, set()).update(entity_ids)

    def revoke(
        self, scope: TenantScope | None, subject: str, collection: str, entity_id: str
    ) -> None:
        """Отзывает у subject'а право на ``entity_id`` (права становятся текущими)."""
        checked = require_scope(scope)
        key = (checked.tenant_id, subject, collection)
        self._allowed.get(key, set()).discard(entity_id)

    def allowed_entities(
        self, scope: TenantScope | None, subject: str, collection: str
    ) -> frozenset[str]:
        """Возвращает разрешённые subject'у canonical ``entity_id`` в скоупе."""
        checked = require_scope(scope)
        key = (checked.tenant_id, subject, collection)
        return frozenset(self._allowed.get(key, ()))


class InMemoryLexicalSearchProvider:
    """Эталон lexical provider для юнит-тестов: тот же вход/выход, что vector.

    Наивный лексический матч (пересечение токенов запроса и документа) —
    достаточно для контракта «те же tenant/policy-ограничения и та же форма
    результата» (6.8); живой ранкинг — ``PgLexicalSearchProvider`` (6.7).
    Применяет ТОТ ЖЕ pre-filter ``allowed_ids`` и скоуп арендатора, возвращает
    backend-уровневые ``SearchHit`` (``backend_id`` == ``entity_id``). Скоуплен
    арендатором.
    """

    def __init__(self) -> None:
        """Создаёт пустой лексический индекс."""
        # (tenant, collection) -> entity_id -> множество токенов документа.
        self._docs: dict[tuple[str, str], dict[str, frozenset[str]]] = {}

    def index_document(
        self, scope: TenantScope | None, collection: str, entity_id: str, content: str
    ) -> None:
        """Индексирует документ ``entity_id`` (токены содержимого) в скоупе."""
        checked = require_scope(scope)
        key = (checked.tenant_id, collection)
        self._docs.setdefault(key, {})[entity_id] = frozenset(content.lower().split())

    def search(
        self,
        scope: TenantScope | None,
        collection: str,
        text: str,
        k: int,
        allowed_ids: Sequence[str],
    ) -> tuple[SearchHit, ...]:
        """Лексический k среди ``allowed_ids`` под скоупом (pre-filter ДО ранга)."""
        checked = require_scope(scope)
        if not allowed_ids:
            return ()
        query_tokens = frozenset(text.lower().split())
        docs = self._docs.get((checked.tenant_id, collection), {})
        allowed = set(allowed_ids)
        scored: list[SearchHit] = []
        for entity_id in sorted(allowed):
            tokens = docs.get(entity_id)
            if tokens is None:
                continue
            overlap = len(query_tokens & tokens)
            if overlap == 0:
                continue
            scored.append(SearchHit(backend_id=entity_id, score=float(overlap)))
        scored.sort(key=lambda hit: (-hit.score, hit.backend_id))
        return tuple(scored[:k])


class ModelRegistryQueryEmbedder:
    """Эмбеддер запроса моделью версии индекса через реестр моделей CH-012.

    Текст эмбеддится ТОЙ ЖЕ моделью+версией, что писала индекс (решение 2):
    реестр CH-012 разрешает модель по ``model_ref.model_id``, а версия сверяется
    точно — несовпадение отвергается ``search.query_model_mismatch`` (не молча
    неверный ранкинг). Незарегистрированная модель — тоже mismatch (модель
    индекса недоступна для эмбеддинга запроса).
    """

    def __init__(self, registry: EmbeddingModelRegistry) -> None:
        """Принимает реестр моделей CH-012 явной зависимостью."""
        self._registry = registry

    def embed_query(self, model_ref: EmbeddingModelRef, text: str) -> tuple[float, ...]:
        """Эмбеддит текст моделью версии индекса (версия сверяется точно).

        Raises:
            FaultError: ``search.query_model_mismatch`` — модель версии индекса
                не зарегистрирована либо её версия/размерность не совпадает.
        """
        try:
            model = self._registry.resolve(model_ref.model_id)
        except FaultError:
            raise_fault(
                "search.query_model_mismatch",
                f"модель индекса {model_ref.model_id!r} недоступна для эмбеддинга "
                "запроса — расстояние несопоставимо",
            )
        if (
            model.ref.model_version != model_ref.model_version
            or model.ref.dimension != model_ref.dimension
        ):
            raise_fault(
                "search.query_model_mismatch",
                f"модель запроса {model.ref.model_id}:{model.ref.model_version} "
                f"(dim {model.ref.dimension}) не совпадает с моделью индекса "
                f"{model_ref.model_id}:{model_ref.model_version} "
                f"(dim {model_ref.dimension}) — иное эмбеддинг-пространство",
            )
        return model.embed((text,))[0]


__all__ = [
    "InMemoryAllowedEntityResolver",
    "InMemoryLexicalSearchProvider",
    "InMemoryPublishedIndexPointer",
    "InMemoryTombstoneRegistry",
    "ModelRegistryQueryEmbedder",
    "tombstone_dominates",
]
