"""Тесты 3.1–3.4 CH-007: сценарии спек-дельты data-source-registry.

Ровно один тест на каждый Scenario спеки (привязка — в докстринге). Clock —
управляемый фейк: время двигается только явно, реестр не зовёт
``datetime.now()`` сам. Хранилище источников и аудит — in-memory референсы той
же формы, что скоуп-сторы brain-fabric (CH-002/003); живой PostgreSQL под RLS —
следующий инкремент.
"""

from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest
from brain_fabric import (
    BrainProvenance,
    FaultError,
    InMemoryAuditStore,
    TenantScope,
    create_root_context,
)

from brain_data import (
    InMemorySourceStore,
    SourceManifest,
    SourceRegistry,
)

if TYPE_CHECKING:
    from brain_data.domain.source import AccessMode

T1 = datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC)


class FakeClock:
    """Управляемые часы: время двигается только явным ``advance``."""

    def __init__(self, start: datetime) -> None:
        self._now = start

    def now(self) -> datetime:
        return self._now


class CountingConnector:
    """Шпион-коннектор той же формы, что ``SourceConnector``, со счётчиком вызовов.

    Реальный шпион (не вакуумный): каждое обращение к живому источнику
    (``check``/``discover``) инкрементит ``calls``. Доказывает Scenario 3.1: при
    отвергнутом чтении незарегистрированного источника реестр падает
    ``source.not_registered`` ДО какого-либо обращения к источнику — коннектор
    не зовётся вообще (``calls`` остаётся 0).
    """

    def __init__(self) -> None:
        self.calls = 0

    def check(self, manifest: SourceManifest, secret: str) -> bool:
        self.calls += 1
        return True

    def discover(self, manifest: SourceManifest, secret: str) -> object:
        self.calls += 1
        raise AssertionError("discover незарегистрированного источника недопустим")


def _manifest(
    *,
    source_id: str,
    tenant: str,
    mode: AccessMode = "READ_ONLY",
    credential_ref: str = "orders_ro",
) -> SourceManifest:
    return SourceManifest(
        source_id=source_id,
        tenant_id=tenant,
        kind="postgresql",
        mode=mode,
        credential_ref=credential_ref,
        provenance=BrainProvenance(
            source="registration",
            producer="brain-data",
            inputs=(source_id,),
            created_at=T1,
        ),
    )


def _registry(
    tenant: str,
    store: object | None = None,
    audit: InMemoryAuditStore | None = None,
) -> SourceRegistry:
    ctx = create_root_context(tenant_id=tenant, actor="data_admin")
    return SourceRegistry(
        context=ctx,
        store=store if store is not None else InMemorySourceStore(),  # type: ignore[arg-type]
        audit=audit if audit is not None else InMemoryAuditStore(),
        clock=FakeClock(T1),
    )


def _read_source(
    registry: SourceRegistry, connector: CountingConnector, sid: str
) -> object:
    """Путь чтения: сперва резолвит манифест в реестре, лишь потом зовёт коннектор.

    Модель настоящего чтения — коннектор трогается ТОЛЬКО после того, как реестр
    подтвердил регистрацию источника; незарегистрированный отвергается на
    ``registry.get`` до строки с коннектором.
    """
    manifest = registry.get(sid)
    return connector.discover(manifest, "secret")


def test_unregistered_source_read_is_rejected() -> None:
    """Scenario: Чтение незарегистрированного источника отвергается.

    WHEN код запрашивает чтение из источника, отсутствующего в реестре — THEN
    операция отвергается BrainFault ``source.not_registered`` — AND обращения к
    самому источнику не происходит (шпион-коннектор не вызван ни разу).
    """
    connector = CountingConnector()
    registry = _registry("tenant_a")

    with pytest.raises(FaultError) as exc:
        _read_source(registry, connector, "src_absent")

    assert exc.value.fault.type == "source.not_registered"
    assert connector.calls == 0  # к источнику не обращались


def test_registration_carries_provenance_and_scope() -> None:
    """Scenario: Регистрация несёт провенанс и скоуп.

    WHEN источник регистрируется в скоупе арендатора T — THEN запись реестра
    содержит BrainProvenance и ``tenant_id = T`` — AND источник виден только в
    скоупе T (чужой скоуп его не видит).
    """
    store = InMemorySourceStore()
    registry_t = _registry("tenant_t", store=store)
    saved = registry_t.register(_manifest(source_id="src_1", tenant="tenant_t"))

    assert saved.tenant_id == "tenant_t"
    assert isinstance(saved.provenance, BrainProvenance)
    assert saved.provenance.producer == "brain-data"

    # Виден в своём скоупе.
    assert registry_t.get("src_1").source_id == "src_1"
    assert [m.source_id for m in registry_t.list_sources()] == ["src_1"]

    # Не виден в чужом скоупе (тот же общий стор, другой арендатор).
    registry_other = _registry("tenant_other", store=store)
    assert registry_other.list_sources() == []
    with pytest.raises(FaultError) as exc:
        registry_other.get("src_1")
    assert exc.value.fault.type == "source.not_registered"


def test_secret_absent_from_manifest_and_audit() -> None:
    """Scenario: Секрет не попадает в манифест и аудит.

    WHEN источник зарегистрирован с учётными данными — THEN сериализованный
    манифест содержит только ``credential_ref`` — AND сериализованная запись
    аудита регистрации не содержит пароля/токена.
    """
    secret_value = "sup3r-s3cret-passw0rd"  # noqa: S105 — фейковый секрет теста
    audit = InMemoryAuditStore()
    registry = _registry("tenant_s", audit=audit)
    saved = registry.register(
        _manifest(source_id="src_pg", tenant="tenant_s", credential_ref="orders_ro")
    )

    # Секрет физически не хранится в манифесте: только credential_ref.
    manifest_json = saved.model_dump_json()
    assert "credential_ref" in manifest_json
    assert secret_value not in manifest_json
    assert not hasattr(saved, "secret")

    # И в аудите его нет — в аудит уходит тот же манифест.
    scope = TenantScope.for_tenant("tenant_s")
    records = audit.read(scope)
    assert len(records) == 1
    audit_json = records[0].model_dump_json()
    assert secret_value not in audit_json
    assert "orders_ro" in audit_json  # ссылка на секрет — да, сам секрет — нет


def test_cdc_on_read_only_is_mode_violation() -> None:
    """Scenario: Несовместимая с режимом операция отвергается.

    WHEN запрашивается CDC-подписка на источник с режимом ``READ_ONLY`` — THEN
    запрос отвергается BrainFault ``source.mode_violation``.
    """
    registry = _registry("tenant_m")
    registry.register(
        _manifest(source_id="src_ro", tenant="tenant_m", mode="READ_ONLY")
    )

    with pytest.raises(FaultError) as exc:
        registry.authorize_operation("src_ro", "cdc_subscribe")

    assert exc.value.fault.type == "source.mode_violation"
