"""CH-028: восемь Scenario — восемь acceptance-тестов на живом PostgreSQL."""

import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING

import psycopg
import pytest
from _action_registry_support import ADMIN_DSN, Database, definition
from psycopg import sql
from pydantic import ValidationError

from brain_fabric import FaultError, TenantScope, create_root_context
from brain_fabric.application.action_registry import (
    ActionAvailability,
    RegisteredActions,
)
from brain_fabric.application.policy_runtime import PolicyRuntime
from brain_fabric.domain.action import ActionPrecondition, ActionReference
from brain_fabric.domain.identity import PermissionRegistry
from brain_fabric.infrastructure.action_schema import JsonSchemaActionValidator
from brain_fabric.infrastructure.postgres_action_registry import PostgresActionStore
from brain_fabric.infrastructure.postgres_scope import ScopedPostgres

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

    from pydantic import JsonValue

    from brain_fabric.domain.policy import EvaluationPoint, PolicyDecision

pytestmark = pytest.mark.integration


@pytest.fixture
def database() -> Iterator[Database]:
    db = Database.create()  # недоступный PG — ошибка, не skip
    try:
        yield db
    finally:
        db.destroy()


def test_registry_survives_restart(database: Database) -> None:
    action = definition()
    with ThreadPoolExecutor(max_workers=2) as workers:
        results = list(
            workers.map(
                lambda _: database.registry.publish(database.context, action), range(2)
            )
        )
    assert results == [action, action]
    code = """
import sys
from brain_fabric import TenantScope
from brain_fabric.domain.action import ActionReference
from brain_fabric.infrastructure.postgres_action_registry import PostgresActionStore
store = PostgresActionStore(sys.argv[1], schema=sys.argv[2])
reference = ActionReference(id='orders.approve', version=1)
action = store.get(TenantScope.for_tenant('tenant_a'), reference)
assert action is not None
print(action.model_dump_json())
"""
    child = subprocess.run(  # noqa: S603 — скрипт и executable заданы тестом
        [sys.executable, "-c", code, database.app_dsn, database.schema],
        check=True,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert type(action).model_validate_json(child.stdout) == action
    assert len(database.store.audit_records(database.scope, action.reference)) == 1
    with pytest.raises(FaultError) as error:
        database.registry.publish(database.context, definition(label="Changed"))
    assert error.value.fault.type == "action.conflict"
    # Ошибка обязательного audit INSERT откатывает уже вставленную definition.
    audit_table = sql.Identifier(database.schema, "publication_audit")
    with psycopg.connect(ADMIN_DSN) as conn:
        conn.execute(sql.SQL("REVOKE INSERT ON {} FROM brain_app").format(audit_table))
    with pytest.raises(FaultError) as unavailable:
        database.registry.publish(database.context, definition(version=2))
    assert unavailable.value.fault.type == "action.unavailable"
    assert (
        database.store.get(database.scope, ActionReference(id=action.id, version=2))
        is None
    )
    with psycopg.connect(ADMIN_DSN) as conn:
        conn.execute(sql.SQL("GRANT INSERT ON {} TO brain_app").format(audit_table))
    # Вложенная мутация транспортного объекта не меняет сохранённый снимок.
    action.input_schema.clear()
    assert database.registry.resolve(database.context, action.reference).input_schema
    with (
        pytest.raises(psycopg.Error),
        ScopedPostgres(database.app_dsn).connection(database.scope) as conn,
    ):
        conn.execute(
            sql.SQL("INSERT INTO {}.publication_audit VALUES (%s,%s,%s,%s)").format(
                sql.Identifier(database.schema)
            ),
            ("tenant_a", "missing", 1, "{}"),
        )
    assert len(database.store.audit_records(database.scope, action.reference)) == 1


def test_registry_forces_tenant_isolation(database: Database) -> None:
    action = database.registry.publish(database.context, definition())
    with pytest.raises(FaultError) as privileged:
        PostgresActionStore(ADMIN_DSN, schema=database.schema)
    assert privileged.value.fault.type == "scope.escalation_denied"
    scope_b = TenantScope.for_tenant("tenant_b")
    assert database.store.get(scope_b, action.reference) is None
    assert database.store.list(scope_b) == ()
    assert database.store.audit_records(scope_b, action.reference) == ()
    with pytest.raises(FaultError):
        database.store.get(None, action.reference)
    table = sql.Identifier(database.schema, "definitions")
    with psycopg.connect(database.app_dsn) as conn:
        assert (
            conn.execute(sql.SQL("SELECT body FROM {}").format(table)).fetchall() == []
        )
    for statement in (sql.SQL("UPDATE {} SET version=2"), sql.SQL("DELETE FROM {}")):
        with (
            pytest.raises(psycopg.Error),
            ScopedPostgres(database.app_dsn).connection(database.scope) as conn,
        ):
            conn.execute(statement.format(table))
    with (
        pytest.raises(psycopg.Error),
        ScopedPostgres(database.app_dsn).connection(scope_b) as conn,
    ):
        conn.execute(
            sql.SQL(
                "INSERT INTO {} (tenant_id,id,version,body) VALUES (%s,%s,%s,%s)"
            ).format(table),
            ("tenant_a", "other", 1, action.model_dump_json()),
        )
    for index in range(2, 5):
        database.registry.publish(database.context, definition(version=index))
    page = database.store.list(database.scope, limit=2)
    assert [item.version for item in page] == [1, 2]
    assert [
        item.version
        for item in database.store.list(
            database.scope, after=page[-1].reference, limit=2
        )
    ] == [3, 4]


def test_registry_checks_current_permissions(database: Database) -> None:
    with pytest.raises(FaultError) as error:
        database.registry.publish(
            database.context, definition(required_permission="orders.typo")
        )
    assert error.value.fault.type == "identity.unknown_permission"
    action = database.registry.publish(database.context, definition())
    availability = ActionAvailability(
        database.registry, database.checker, database.state, database.policy
    )
    assert availability.evaluate(database.context, action.reference, "order_1").enabled
    database.directory.revoke_role(database.context, binding_id=database.binding.id)
    forged = database.context.model_copy(
        update={"permissions": ("orders.approve", "actions.register")}
    )
    assert not availability.evaluate(forged, action.reference, "order_1").enabled
    with pytest.raises(FaultError) as denied:
        database.registry.validate_input(
            forged, action.reference, {"amount": 1, "currency": "TRY"}
        )
    assert denied.value.fault.type == "action.denied"
    with pytest.raises(FaultError):
        database.registry.publish(forged, definition(version=2))


def test_registry_validates_input_schema(database: Database) -> None:
    for schema in (
        {"type": "file"},
        {"type": "object", "$ref": "http://localhost/private"},
        {"type": "object", "properties": {"x": {"type": "string", "pattern": "a+"}}},
        {"type": "object", "required": 42},
    ):
        with pytest.raises(FaultError):
            database.registry.publish(database.context, definition(input_schema=schema))
    action = database.registry.publish(database.context, definition())
    payloads: tuple[dict[str, JsonValue], ...] = (
        {"amount": -1, "currency": "TRY"},
        {"amount": "1", "currency": "TRY"},
        {"amount": True, "currency": "TRY"},
        {"amount": 1},
        {"amount": 1, "currency": "EUR"},
        {"amount": 1, "currency": "TRY", "extra": 1},
    )
    for payload in payloads:
        with pytest.raises(FaultError) as error:
            database.registry.validate_input(
                database.context, action.reference, payload
            )
        assert error.value.fault.type == "action.invalid_input"
    assert database.registry.validate_input(
        database.context, action.reference, {"amount": 1.5, "currency": "TRY"}
    )


def test_registry_evaluates_backend_state(database: Database) -> None:
    action = database.registry.publish(
        database.context,
        definition(
            preconditions=(
                ActionPrecondition(key="status", operator="equals", value="pending"),
            )
        ),
    )
    availability = ActionAvailability(
        database.registry, database.checker, database.state, database.policy
    )
    assert availability.evaluate(database.context, action.reference, "order_1").enabled
    database.state.value = {"status": "closed"}
    assert not availability.evaluate(
        database.context, action.reference, "order_1"
    ).enabled
    database.state.value = {}
    assert not availability.evaluate(
        database.context, action.reference, "order_1"
    ).enabled
    with pytest.raises(FaultError) as error:
        availability.evaluate(database.context, action.reference, "foreign")
    assert error.value.fault.type == "action.invalid_state"


def test_registry_evaluates_current_policy(database: Database) -> None:
    action = database.registry.publish(
        database.context, definition(requires_approval=True)
    )
    availability = ActionAvailability(
        database.registry, database.checker, database.state, database.policy
    )
    assert availability.evaluate(
        database.context, action.reference, "order_1"
    ).requires_approval
    denied = ActionAvailability(
        database.registry,
        database.checker,
        database.state,
        PolicyRuntime(policy_id="deny", denied_tenants=("tenant_a",)),
    )
    result = denied.evaluate(database.context, action.reference, "order_1")
    assert not result.enabled and result.requires_approval

    # Backend policy port подаёт require_approval без клиентского готового decision.
    class ApprovalPolicy(PolicyRuntime):
        def evaluate(
            self,
            point: EvaluationPoint,
            scope: TenantScope,
            resource: str,
            *,
            columns: Sequence[str] = (),
        ) -> PolicyDecision:
            return (
                super()
                .evaluate(point, scope, resource)
                .model_copy(update={"decision": "require_approval"})
            )

    ordinary = database.registry.publish(database.context, definition(version=2))
    requires = ActionAvailability(
        database.registry,
        database.checker,
        database.state,
        ApprovalPolicy(policy_id="approval"),
    )
    assert requires.evaluate(
        database.context, ordinary.reference, "order_1"
    ).requires_approval

    class ForeignPolicy(PolicyRuntime):
        def evaluate(
            self,
            point: EvaluationPoint,
            scope: TenantScope,
            resource: str,
            *,
            columns: Sequence[str] = (),
        ) -> PolicyDecision:
            return super().evaluate(point, TenantScope.for_tenant("foreign"), resource)

    foreign = ActionAvailability(
        database.registry,
        database.checker,
        database.state,
        ForeignPolicy(policy_id="foreign"),
    )
    with pytest.raises(FaultError) as error:
        foreign.evaluate(database.context, ordinary.reference, "order_1")
    assert error.value.fault.type == "policy.decision_missing"


def test_registry_pins_compensation(database: Database) -> None:
    ref = ActionReference(id="orders.undo", version=1)
    with pytest.raises(FaultError):
        database.registry.publish(database.context, definition(compensation=ref))
    with pytest.raises(ValidationError):
        definition(compensation=ActionReference(id="orders.approve", version=1))
    database.registry.publish(database.context, definition(id="orders.undo"))
    action = database.registry.publish(database.context, definition(compensation=ref))
    database.registry.publish(database.context, definition(id="orders.undo", version=2))
    assert (
        database.registry.resolve(database.context, action.reference).compensation
        == ref
    )
    other_context = create_root_context(
        tenant_id="tenant_b", actor=database.context.actor
    )
    with pytest.raises(FaultError) as error:
        database.registry.resolve(other_context, ref)
    assert error.value.fault.type == "action.not_found"


def test_registry_returns_stable_input_digest(database: Database) -> None:
    action = database.registry.publish(database.context, definition())
    inputs: tuple[dict[str, JsonValue], ...] = (
        {"amount": 1, "currency": "TRY"},
        {"currency": "TRY", "amount": 1},
        {"amount": 2, "currency": "TRY"},
    )
    results = [
        database.registry.validate_input(database.context, action.reference, value)
        for value in inputs
    ]
    assert results[0].input_digest == results[1].input_digest != results[2].input_digest
    fresh = PostgresActionStore(database.app_dsn, schema=database.schema)
    assert fresh.get(database.scope, action.reference) == action
    assert len(fresh.audit_records(database.scope, action.reference)) == 1
    assert database.state.value == {"status": "pending"}


def test_input_mutation_during_boundary_validation_cannot_change_digest(
    database: Database,
) -> None:
    action = database.registry.publish(database.context, definition())
    original: dict[str, JsonValue] = {"amount": 1, "currency": "TRY"}

    class MutatingValidator(JsonSchemaActionValidator):
        def validate(
            self, schema: dict[str, JsonValue], payload: dict[str, JsonValue]
        ) -> None:
            original["amount"] = -1
            super().validate(schema, payload)

    registry = RegisteredActions(
        database.store,
        PermissionRegistry(("orders.approve",)),
        database.checker,
        MutatingValidator(),
    )
    result = registry.validate_input(database.context, action.reference, original)
    assert result.canonical_input == '{"amount":1,"currency":"TRY"}'
    assert original["amount"] == -1
