"""Координатор epoch: параллельный сбор позиций и разрешение намерения (CH-008).

Координатор — точка, где абстрактный «срез предприятия на момент» становится
конкретным :class:`~brain_data.domain.epoch.EnterpriseEpoch`. Семантика —
вариант 2 design.md: позиции зарегистрированных источников (CH-007) снимаются
*параллельно* (поставщики блокирующие — обёрнуты в ``ThreadPoolExecutor``), а
манифест фиксирует *окно среза* (``window_start`` / ``window_end`` — моменты
первой и последней снятой позиции). «Стоп мира» невозможен (мы не владеем
источниками клиента), поэтому глобальной атомарности нет — есть измеримое окно.

Недоступный или просроченный источник epoch не блокирует: его позиция
записывается как ``missing`` (значения нет), а класс epoch выводится
:func:`~brain_data.domain.epoch.derive_epoch_class` — хотя бы одна ``missing``
или ``lower_bound`` даёт ``BEST_EFFORT`` (ADR-0005: молчаливой деградации не
существует; перечень пропусков виден в манифесте).

Таймаут на источник — инжектируемая константа конструктора (рулинг открытого
вопроса design.md: политика — константа контроллера, не per-source из манифеста;
per-source override — YAGNI до появления потребности). Все позиции стартуют
одновременно, поэтому таймаут реализован общим дедлайном от начала сбора —
латентность ``create_epoch`` ограничена ~таймаутом независимо от числа зависших
источников. Граница гарантии: отмена не прерывает уже идущий блокирующий вызов —
зависший поток провайдера может пережить ``create_epoch``, но не блокирует его
(executor освобождается ``shutdown(wait=False, cancel_futures=True)``). Секрет
каждого источника берётся из ``SecretStore`` в момент снятия позиции и
поставщику передаётся аргументом — между вызовами не хранится (design.md §1).

Скоуп координатора — скоуп реестра (единый источник истины):
``create_epoch``/``resolve_epoch`` не принимают скоуп аргументом, а выводят его
из :attr:`~brain_data.application.registry.SourceRegistry.scope` — источники
среза, ``tenant_id`` epoch и скоуп хранилища согласованы по построению
(рассинхрон «источники арендатора A, epoch арендатора B» невозможен).

Слоистость (§20): координатор живёт в application и зависит только от портов —
реестра (:class:`~brain_data.application.registry.SourceRegistry`), поставщиков
позиций (:class:`PositionProvider`), секретов (:class:`SecretStore`), часов
(:class:`Clock`) и хранилища epoch (:class:`EpochStore`). Тяжёлые драйверы (LSN,
binlog, etag) — за адаптерами поставщиков в infrastructure; координатор их не
импортирует.
"""

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FuturesTimeoutError
from typing import TYPE_CHECKING, Protocol
from uuid import uuid4

from brain_fabric.domain.fault import raise_fault
from brain_fabric.domain.provenance import BrainProvenance

from brain_data.domain.epoch import EnterpriseEpoch, EpochPosition, derive_epoch_class

if TYPE_CHECKING:
    from concurrent.futures import Future
    from datetime import datetime

    from brain_fabric.domain.scope import TenantScope

    from brain_data.application.registry import Clock, SourceRegistry
    from brain_data.application.secrets import SecretStore
    from brain_data.domain.epoch import EpochKind
    from brain_data.domain.source import SourceManifest


class PositionProvider(Protocol):
    """Порт поставщика позиции одного типа источника.

    Поставщик снимает позицию живого источника (LSN/binlog/etag/…) и возвращает
    готовую :class:`EpochPosition` с видом точности (ADR-0005). Секрет приходит
    аргументом в момент снятия — поставщик его не хранит и не извлекает сам.

    Провал снятия (недоступный источник, ошибка драйвера) поставщик *поднимает*
    исключением — превращение в ``missing`` позицию делает координатор, чтобы
    решение «epoch не блокируется» жило в одном месте. Чтобы ``missing`` позиция
    несла корректный вид системы даже без снятого значения, поставщик объявляет
    свой :attr:`kind`.
    """

    @property
    def kind(self) -> EpochKind:
        """Вид позиции этого поставщика (``pg_lsn``/``mysql_binlog``/…)."""
        ...

    def position(self, manifest: SourceManifest, secret: str) -> EpochPosition:
        """Снимает позицию источника как :class:`EpochPosition`.

        Args:
            manifest: манифест зарегистрированного источника (без секрета).
            secret: значение секрета из ``SecretStore`` — только на время вызова.

        Returns:
            Снятая позиция с видом точности (``exact``/``lower_bound``).

        Raises:
            Exception: источник недоступен или снятие не удалось — координатор
                трактует это как ``missing`` позицию.
        """
        ...


class EpochStore(Protocol):
    """Порт иммутабельного хранилища epoch (форма ``InMemoryEpochStore``, CH-008)."""

    def append(
        self, scope: TenantScope | None, epoch: EnterpriseEpoch
    ) -> EnterpriseEpoch:
        """Дописывает epoch в скоупе его арендатора (append-only)."""
        ...

    def read(self, scope: TenantScope | None) -> list[EnterpriseEpoch]:
        """Возвращает epoch только своего арендатора."""
        ...


# Тип источника (CH-007) → вид позиции epoch (CH-008) для ``missing`` без
# поставщика: даже когда снять нечем, позиция несёт корректный вид системы.
_KIND_BY_SOURCE_TYPE: dict[str, EpochKind] = {
    "postgresql": "pg_lsn",
    "mysql": "mysql_binlog",
    "file": "file_version",
    "object_storage": "object_etag",
}


class EpochCoordinator:
    """Собирает epoch по источникам скоупа и разрешает временное намерение.

    Поставщики позиций сопоставлены типу источника (``SourceType`` →
    :class:`PositionProvider`): координатор по ``manifest.kind`` выбирает нужный.
    Источник без поставщика (тип, для которого позиция ещё не реализована —
    например, стрим до волны 1b) даёт ``missing`` — epoch всё равно создаётся.
    """

    def __init__(
        self,
        registry: SourceRegistry,
        providers: dict[str, PositionProvider],
        secrets: SecretStore,
        store: EpochStore,
        clock: Clock,
        *,
        per_source_timeout_seconds: float,
    ) -> None:
        """Собирает координатор из портов реестра/поставщиков/секретов/хранилища.

        Args:
            registry: реестр источников (CH-007) — источники скоупа для среза
                и точка истины скоупа координатора (``registry.scope``).
            providers: поставщики позиций по типу источника (``kind`` → провайдер).
            secrets: хранилище секретов — DSN/конфиг источника в момент снятия.
            store: иммутабельное хранилище epoch.
            clock: часы — момент снятия каждой позиции (границы окна среза).
            per_source_timeout_seconds: таймаут снятия одной позиции; источник,
                не уложившийся в него, даёт ``missing`` (рулинг design.md —
                константа контроллера).
        """
        self._registry = registry
        self._providers = providers
        self._secrets = secrets
        self._store = store
        self._clock = clock
        self._timeout = per_source_timeout_seconds

    def create_epoch(self) -> EnterpriseEpoch:
        """Создаёт epoch: параллельный сбор позиций по всем источникам скоупа.

        Позиции всех зарегистрированных источников снимаются параллельно с
        таймаутом на источник; недоступный/просроченный источник даёт ``missing``
        (epoch не блокируется). Окно среза — моменты первой и последней снятой
        позиции (``Clock``). Класс выводится из точностей; манифест несёт
        провенанс (создание epoch — артефакт, INV-DATA-001).

        Единый источник истины скоупа — реестр (:attr:`SourceRegistry.scope`):
        источники среза, ``tenant_id`` epoch и скоуп сохранения выводятся из
        него. Аргумента-скоупа нет намеренно: позиции арендатора A не могут
        быть сохранены как epoch арендатора B по построению — рассинхрон
        «источники из одного скоупа, tenant из другого» невозможен.

        Returns:
            Сохранённый иммутабельный :class:`EnterpriseEpoch`.

        Raises:
            FaultError: ``epoch.missing`` — в скоупе нет зарегистрированных
                источников (epoch без позиций не имеет смысла).
        """
        scope = self._registry.scope
        manifests = self._registry.list_sources()
        if not manifests:
            raise_fault(
                "epoch.missing",
                "нет зарегистрированных источников в скоупе — epoch не из чего создать",
            )
        collected = self._collect(manifests)
        positions = tuple(position for position, _ in collected)
        moments = [moment for _, moment in collected]

        window_start = min(moments)
        window_end = max(moments)

        epoch_id = f"epc_{uuid4().hex}"
        epoch = EnterpriseEpoch(
            id=epoch_id,
            tenant_id=scope.tenant_id,
            epoch_class=derive_epoch_class(positions),
            window_start=window_start,
            window_end=window_end,
            positions=positions,
            provenance=BrainProvenance(
                source=f"epoch:{epoch_id}",
                producer="brain-data",
                inputs=tuple(manifest.source_id for manifest in manifests),
                created_at=window_end,
            ),
        )
        return self._store.append(scope, epoch)

    def _collect(
        self, manifests: list[SourceManifest]
    ) -> list[tuple[EpochPosition, datetime]]:
        """Снимает позиции всех источников параллельно (таймаут на источник).

        Каждая позиция сопровождается моментом снятия (``Clock``) — из них
        считается окно среза. Позиции возвращаются в порядке источников реестра
        (детерминированный манифест), а не в порядке готовности задач.

        Все задачи стартуют одновременно, поэтому таймаут на источник реализован
        общим дедлайном от начала сбора: каждая позиция обязана быть снята в
        пределах таймаута от своего старта, а латентность сбора ограничена
        ~таймаутом. Executor освобождается ``shutdown(wait=False,
        cancel_futures=True)`` — зависший поток провайдера может пережить
        ``create_epoch``, но не блокирует его (``with``-выход ждал бы завершения
        всех потоков, поэтому управление явное).
        """
        if not manifests:
            return []
        pool = ThreadPoolExecutor(max_workers=len(manifests))
        try:
            deadline = time.monotonic() + self._timeout
            futures = [pool.submit(self._take_one, manifest) for manifest in manifests]
            return [
                self._resolve_future(manifest, future, deadline)
                for manifest, future in zip(manifests, futures, strict=True)
            ]
        finally:
            pool.shutdown(wait=False, cancel_futures=True)

    def _resolve_future(
        self,
        manifest: SourceManifest,
        future: Future[tuple[EpochPosition, datetime]],
        deadline: float,
    ) -> tuple[EpochPosition, datetime]:
        """Ждёт результат снятия позиции до дедлайна; провал → ``missing``.

        Недоступный источник (исключение поставщика), отсутствие поставщика для
        типа или превышение дедлайна дают ``missing`` позицию — epoch не
        блокируется (design.md вариант 2). Момент ``missing``-позиции — текущий
        момент часов (она тоже участвует в окне среза как факт попытки).
        """
        try:
            remaining = max(0.0, deadline - time.monotonic())
            return future.result(timeout=remaining)
        except FuturesTimeoutError:
            future.cancel()
            return self._missing_for(manifest)
        except Exception:  # любой провал снятия трактуется как missing (design.md)
            return self._missing_for(manifest)

    def _missing_for(self, manifest: SourceManifest) -> tuple[EpochPosition, datetime]:
        """Строит ``missing`` позицию источника с моментом попытки (окно среза).

        Момент — текущий момент часов: недоступный источник тоже участвует в
        окне как факт попытки снять позицию.
        """
        missing = EpochPosition(
            source_id=manifest.source_id,
            kind=self._kind_for(manifest),
            value=None,
            accuracy="missing",
        )
        return (missing, self._clock.now())

    def _take_one(self, manifest: SourceManifest) -> tuple[EpochPosition, datetime]:
        """Снимает позицию одного источника через сопоставленного поставщика.

        Отсутствие поставщика для типа источника — тоже провал снятия (даст
        ``missing`` наверху). Секрет берётся из ``SecretStore`` в момент вызова.
        """
        provider = self._providers.get(manifest.kind)
        if provider is None:
            msg = f"нет поставщика позиции для типа источника {manifest.kind!r}"
            raise LookupError(msg)
        secret = self._secrets.get(manifest.credential_ref)
        position = provider.position(manifest, secret)
        return (position, self._clock.now())

    def _kind_for(self, manifest: SourceManifest) -> EpochKind:
        """Определяет вид ``missing`` позиции: у поставщика, иначе по типу источника.

        Если поставщик для типа есть — берётся его :attr:`PositionProvider.kind`
        (единый источник истины вида). Если поставщика нет (тип без реализации
        позиции) — вид выводится из типа источника таблицей соответствия.
        """
        provider = self._providers.get(manifest.kind)
        if provider is not None:
            return provider.kind
        return _KIND_BY_SOURCE_TYPE.get(manifest.kind, "stream_offset")

    def resolve_epoch(self, at: datetime) -> EnterpriseEpoch | None:
        """Разрешает временное намерение ``at`` в ближайший epoch ≤ ``at``.

        Возвращает epoch с максимальным моментом создания
        (``provenance.created_at``), не превышающим ``at``. Момент раньше первого
        epoch даёт явное ``None`` — «нет epoch», а не подмена ближайшим будущим
        (спек-дельта: отсутствие подходящего epoch — явный ответ). ``None`` —
        та же форма «нет», что у ``EpochStore.get`` (§6: явный типизированный
        исход, не исключение потока управления). Скоуп разрешения — скоуп
        реестра (:attr:`SourceRegistry.scope`), как и при создании.

        Args:
            at: момент намерения («вчера 14:00»).

        Returns:
            Ближайший epoch с ``created_at ≤ at`` либо ``None``, если такого нет.
        """
        candidates = [
            epoch
            for epoch in self._store.read(self._registry.scope)
            if epoch.provenance.created_at <= at
        ]
        if not candidates:
            return None
        return max(candidates, key=lambda epoch: epoch.provenance.created_at)


__all__ = ["EpochCoordinator", "EpochStore", "PositionProvider"]
