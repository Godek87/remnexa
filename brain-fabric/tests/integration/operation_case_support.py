"""Живые фабрики CH-034: отдельная БД, настоящий RBAC и EventTransport."""

import os
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from typing import TYPE_CHECKING

import psycopg
from psycopg import sql

from brain_fabric import EventTypeRegistry, PolicyRuntime, create_root_context
from brain_fabric.application.identity import RbacPermissionChecker
from brain_fabric.application.operation_case import OperationCaseService
from brain_fabric.application.operation_case_ports import (
    CaseCommand,
    OperationCaseStore,
)
from brain_fabric.domain.identity import (
    PermissionRegistry,
    Principal,
    Role,
    RoleBinding,
)
from brain_fabric.domain.operation_case import (
    CaseDeadline,
    CaseDetails,
    CaseEntity,
    CaseFinancials,
    CaseOwner,
)
from brain_fabric.domain.scope import TenantScope
from brain_fabric.infrastructure.operation_case_postgres import (
    PostgresOperationCaseStore,
)
from brain_fabric.infrastructure.postgres_event_transport import PostgresEventTransport
from brain_fabric.infrastructure.postgres_identity import PostgresIdentityStore

if TYPE_CHECKING:
    from brain_fabric.domain.context import BrainContext


ADMIN = os.environ.get(
    "BRAIN_CASE_PG_ADMIN_DSN",
    os.environ.get("BRAIN_FABRIC_PG_ADMIN_DSN", "postgresql://localhost:5432/fabric"),
)
APP = os.environ.get(
    "BRAIN_CASE_PG_APP_DSN",
    os.environ.get(
        "BRAIN_FABRIC_PG_APP_DSN", "postgresql://brain_app@localhost:5432/fabric"
    ),
)
PERMISSIONS = ("operation_case.read", "operation_case.write")


def identity_id(value: str) -> str:
    return f"{value}_{os.environ['CH034_IDENTITY_SCHEMA']}"


def identity_dsn() -> str:
    return psycopg.conninfo.make_conninfo(
        APP, options=f"-c search_path={os.environ['CH034_IDENTITY_SCHEMA']},pg_catalog"
    )


def context(tenant: str = "tenant_a") -> BrainContext:
    return create_root_context(
        tenant_id=identity_id(tenant), actor=identity_id("operator")
    )


def details() -> CaseDetails:
    return CaseDetails(
        domain="textile",
        type="order_fulfillment",
        domain_state="NEW",
        priority="HIGH",
        owner=CaseOwner(kind="principal", id=identity_id("operator")),
        related_entities=(CaseEntity(type="order", id="order_1083"),),
        financials=CaseFinancials(
            expected_cost=Decimal("42000.1234"),
            actual_cost=Decimal("39700.0001"),
            currency="TRY",
        ),
        deadlines=(
            CaseDeadline(name="completion", at=datetime(2026, 12, 1, tzinfo=UTC)),
        ),
    )


def service(schema: str) -> OperationCaseService:
    identities = PostgresIdentityStore(identity_dsn())
    checker = RbacPermissionChecker(identities, PermissionRegistry(PERMISSIONS))
    store: OperationCaseStore = PostgresOperationCaseStore(APP, schema=schema)
    return OperationCaseService(store, checker, identities)


def transport(schema: str) -> PostgresEventTransport:
    registry = EventTypeRegistry()
    registry.register("operation_case.changed", version=1)
    registry.register("policy.denied", version=1)
    return PostgresEventTransport(
        APP,
        registry,
        PolicyRuntime(policy_id="ch034"),
        schema=schema,
        lease_seconds=0.5,
        poll_seconds=0.05,
    )


def seed_identity() -> None:
    store = PostgresIdentityStore(identity_dsn())
    for tenant in ("tenant_a", "tenant_b"):
        tenant = identity_id(tenant)
        scope = TenantScope.for_tenant(tenant)
        store.save_principal(
            scope,
            Principal(id=identity_id("operator"), tenant_id=tenant, display="Operator"),
        )
        store.save_role(
            scope,
            Role(
                id=identity_id("writer"),
                tenant_id=tenant,
                name="writer",
                permissions=PERMISSIONS,
            ),
        )
        store.save_binding(
            scope,
            RoleBinding(
                id=identity_id("binding"),
                tenant_id=tenant,
                role_id=identity_id("writer"),
                subject_kind="principal",
                subject_id=identity_id("operator"),
            ),
        )


@dataclass(frozen=True)
class CaseDatabase:
    schema: str
    event_schema: str

    @property
    def scope(self) -> TenantScope:
        return TenantScope.from_context(context())

    @property
    def store(self) -> PostgresOperationCaseStore:
        return PostgresOperationCaseStore(APP, schema=self.schema)

    @property
    def service(self) -> OperationCaseService:
        return service(self.schema)

    def create(self, case_id: str = "case1") -> CaseCommand:
        command = CaseCommand(
            id=f"create_{case_id}",
            case_id=case_id,
            expected_version=0,
            details=details(),
        )
        self.service.execute(context(), command)
        return command

    def count(self, table: str) -> int:
        with psycopg.connect(ADMIN) as conn:
            row = conn.execute(
                sql.SQL("SELECT count(*) FROM {}").format(
                    sql.Identifier(self.schema, table)
                )
            ).fetchone()
            assert row is not None
            return int(row[0])
