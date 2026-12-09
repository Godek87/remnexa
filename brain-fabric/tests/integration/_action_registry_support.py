"""Изолированный живой PG-стенд CH-028; существующие схемы не изменяются."""

import os
from dataclasses import dataclass
from typing import TYPE_CHECKING
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo

from brain_fabric import BrainContext, TenantScope, create_root_context
from brain_fabric.application.action_registry import (
    ActionPolicy,
    ActionRegistry,
    ActionSchemaValidator,
    ActionStore,
    RegisteredActions,
)
from brain_fabric.application.identity import (
    AuditedIdentityDirectory,
    PermissionChecker,
    RbacPermissionChecker,
)
from brain_fabric.application.policy_runtime import PolicyRuntime
from brain_fabric.domain.action import ActionDefinition
from brain_fabric.domain.identity import PermissionRegistry, RoleBinding
from brain_fabric.infrastructure.action_registry_schema import install_action_registry
from brain_fabric.infrastructure.action_schema import JsonSchemaActionValidator
from brain_fabric.infrastructure.audit_store import InMemoryAuditStore
from brain_fabric.infrastructure.postgres_action_registry import PostgresActionStore
from brain_fabric.infrastructure.postgres_identity import (
    IDENTITY_SCHEMA_SQL,
    PostgresIdentityStore,
)

if TYPE_CHECKING:
    from pydantic import JsonValue

ADMIN_DSN = os.environ.get(
    "BRAIN_FABRIC_PG_ADMIN_DSN", "postgresql://localhost:5432/fabric"
)
APP_DSN = os.environ.get(
    "BRAIN_FABRIC_PG_APP_DSN", "postgresql://brain_app@localhost:5432/fabric"
)


@dataclass
class State:
    value: dict[str, JsonValue] | None

    def read(
        self, context: BrainContext, entity_id: str
    ) -> dict[str, JsonValue] | None:
        if context.tenant_id != "tenant_a" or entity_id != "order_1":
            return None
        return self.value


@dataclass
class Database:
    schema: str
    app_dsn: str
    store: PostgresActionStore
    registry: RegisteredActions
    checker: PermissionChecker
    directory: AuditedIdentityDirectory
    context: BrainContext
    binding: RoleBinding
    state: State
    policy: ActionPolicy

    @classmethod
    def create(cls) -> Database:
        schema = f"ch028_{uuid4().hex}"
        with psycopg.connect(ADMIN_DSN) as conn:
            conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
            conn.execute(
                sql.SQL("SET search_path TO {}, pg_catalog").format(
                    sql.Identifier(schema)
                )
            )
            conn.execute(IDENTITY_SCHEMA_SQL)
            install_action_registry(conn, schema)
        app_dsn = make_conninfo(APP_DSN, options=f"-csearch_path={schema},pg_catalog")
        store = PostgresActionStore(app_dsn, schema=schema)
        store_port: ActionStore = store
        permissions = PermissionRegistry(("actions.register", "orders.approve"))
        identities = PostgresIdentityStore(app_dsn)
        checker: PermissionChecker = RbacPermissionChecker(identities, permissions)
        directory = AuditedIdentityDirectory(
            identities, InMemoryAuditStore(), permissions
        )
        context = create_root_context(tenant_id="tenant_a", actor="bootstrap")
        principal = directory.create_principal(context, display="Operator")
        role = directory.create_role(
            context, name="operator", permissions=("actions.register", "orders.approve")
        )
        binding = directory.grant_role(
            context, role_id=role.id, subject_kind="principal", subject_id=principal.id
        )
        context = create_root_context(tenant_id="tenant_a", actor=principal.id)
        schemas: ActionSchemaValidator = JsonSchemaActionValidator()
        registry = RegisteredActions(store_port, permissions, checker, schemas)
        registry_port: ActionRegistry = registry
        assert registry_port is registry
        policy: ActionPolicy = PolicyRuntime(policy_id="actions")
        return cls(
            schema,
            app_dsn,
            store,
            registry,
            checker,
            directory,
            context,
            binding,
            State({"status": "pending"}),
            policy,
        )

    def destroy(self) -> None:
        with psycopg.connect(ADMIN_DSN) as conn:
            conn.execute(
                sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(self.schema))
            )

    @property
    def scope(self) -> TenantScope:
        return TenantScope.from_context(self.context)


def definition(**changes: object) -> ActionDefinition:
    value: dict[str, object] = {
        "tenant_id": "tenant_a",
        "id": "orders.approve",
        "version": 1,
        "label": "Approve order",
        "required_permission": "orders.approve",
        "requires_approval": False,
        "input_schema": {
            "type": "object",
            "properties": {
                "amount": {"type": "number", "minimum": 0},
                "currency": {"type": "string", "enum": ["TRY", "USD"]},
            },
            "required": ["amount", "currency"],
            "additionalProperties": False,
        },
    }
    value.update(changes)
    return ActionDefinition.model_validate(value)
