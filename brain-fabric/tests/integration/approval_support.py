"""Изолированный живой стенд CH-035 с каноническими RBAC/cases/actions/transport."""

import json
import os
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo

from brain_fabric import EventTypeRegistry, PolicyRuntime, create_root_context
from brain_fabric.application.action_registry import ActionRegistry, RegisteredActions
from brain_fabric.application.approval import ApprovalQueue
from brain_fabric.application.approval_authority import ApprovalAuthority
from brain_fabric.application.approval_policy import (
    ApprovalPolicyProvider,
    ConfiguredApprovalPolicyProvider,
)
from brain_fabric.application.approval_ports import (
    ApprovalCommand,
    ApprovalOperation,
    ApprovalStore,
    ApprovalSubmission,
)
from brain_fabric.application.identity import RbacPermissionChecker
from brain_fabric.application.operation_case import OperationCaseService
from brain_fabric.application.operation_case_ports import (
    CaseCommand,
    OperationCaseStore,
)
from brain_fabric.domain.action import ActionDefinition, ActionReference
from brain_fabric.domain.approval import ApprovalBinding, ApprovalRequest
from brain_fabric.domain.approval_policy import (
    ApprovalPolicy,
    ApprovalPolicyBinding,
    ApprovalStep,
)
from brain_fabric.domain.identity import (
    PermissionRegistry,
    Principal,
    Role,
    RoleBinding,
)
from brain_fabric.domain.operation_case import CaseDetails, CaseOwner
from brain_fabric.domain.scope import TenantScope
from brain_fabric.infrastructure.action_registry_schema import install_action_registry
from brain_fabric.infrastructure.action_schema import JsonSchemaActionValidator
from brain_fabric.infrastructure.approval_postgres import PostgresApprovalStore
from brain_fabric.infrastructure.approval_schema import migrate_approvals
from brain_fabric.infrastructure.event_transport_schema import install_event_transport
from brain_fabric.infrastructure.operation_case_postgres import (
    PostgresOperationCaseStore,
)
from brain_fabric.infrastructure.operation_case_schema import migrate_operation_cases
from brain_fabric.infrastructure.postgres_action_registry import PostgresActionStore
from brain_fabric.infrastructure.postgres_event_transport import PostgresEventTransport
from brain_fabric.infrastructure.postgres_identity import (
    IDENTITY_SCHEMA_SQL,
    PostgresIdentityStore,
)

if TYPE_CHECKING:
    from brain_fabric.domain.context import BrainContext

ADMIN = os.environ.get(
    "BRAIN_APPROVAL_PG_ADMIN_DSN",
    os.environ.get("BRAIN_FABRIC_PG_ADMIN_DSN", "postgresql://localhost:5432/fabric"),
)
APP = os.environ.get(
    "BRAIN_APPROVAL_PG_APP_DSN",
    os.environ.get(
        "BRAIN_FABRIC_PG_APP_DSN", "postgresql://brain_app@localhost:5432/fabric"
    ),
)
PERMISSIONS = (
    "approval.request",
    "approval.decide",
    "approval.read",
    "approval.revoke",
    "operation_case.read",
    "operation_case.write",
    "actions.register",
    "orders.execute",
    "orders.approve",
)
ACTORS = ("requester", "approver1", "approver2", "admin", "outsider")


@dataclass
class Clock:
    value: datetime

    def __call__(self) -> datetime:
        return self.value


def default_policy(identity_schema: str) -> ApprovalPolicy:
    return ApprovalPolicy(
        id="approval_policy",
        version=1,
        autonomy="APPROVAL",
        ttl_seconds=300,
        steps=tuple(
            ApprovalStep(
                principal_id=f"{actor}_{identity_schema}", permission="orders.approve"
            )
            for actor in ("approver1", "approver2")
        ),
    )


@dataclass
class ApprovalDatabase:
    schema: str
    case_schema: str
    action_schema: str
    event_schema: str
    identity_schema: str
    clock: Clock
    policy: ApprovalPolicy

    @classmethod
    def create(cls) -> ApprovalDatabase:
        stem = f"ch035_{uuid4().hex}"
        identity = f"{stem}_identity"
        db = cls(
            f"{stem}_approval",
            f"{stem}_cases",
            f"{stem}_actions",
            f"{stem}_events",
            identity,
            Clock(datetime.now(UTC)),
            default_policy(identity),
        )
        try:
            db._install()
            db._seed()
            for tenant in ("tenant_a", "tenant_b"):
                db.publish(tenant=tenant)
                db.create_case(tenant=tenant)
        except BaseException:
            db.destroy()
            raise
        return db

    def _install(self) -> None:
        with psycopg.connect(ADMIN) as conn:
            assert 170000 <= conn.info.server_version < 180000
            conn.execute(
                sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(self.identity_schema))
            )
            conn.execute(
                sql.SQL("GRANT USAGE ON SCHEMA {} TO brain_app").format(
                    sql.Identifier(self.identity_schema)
                )
            )
            conn.execute(
                sql.SQL("SET LOCAL search_path TO {},pg_catalog").format(
                    sql.Identifier(self.identity_schema)
                )
            )
            conn.execute(IDENTITY_SCHEMA_SQL)
            install_action_registry(conn, self.action_schema)
            install_event_transport(
                conn, schema=self.event_schema, app_role="brain_app"
            )
        migrate_operation_cases(ADMIN, schema=self.case_schema)
        migrate_approvals(ADMIN, schema=self.schema)
        migrate_approvals(ADMIN, schema=self.schema)

    def destroy(self) -> None:
        with psycopg.connect(ADMIN) as conn:
            for schema in (
                self.schema,
                self.case_schema,
                self.action_schema,
                self.event_schema,
                self.identity_schema,
            ):
                conn.execute(
                    sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(
                        sql.Identifier(schema)
                    )
                )

    def identity_id(self, name: str) -> str:
        return f"{name}_{self.identity_schema}"

    def context(
        self, actor: str = "requester", tenant: str = "tenant_a"
    ) -> BrainContext:
        return create_root_context(
            tenant_id=self.identity_id(tenant), actor=self.identity_id(actor)
        )

    @property
    def scope(self) -> TenantScope:
        return TenantScope.from_context(self.context())

    @property
    def identities(self) -> PostgresIdentityStore:
        dsn = make_conninfo(
            APP, options=f"-c search_path={self.identity_schema},pg_catalog"
        )
        return PostgresIdentityStore(dsn)

    @property
    def checker(self) -> RbacPermissionChecker:
        return RbacPermissionChecker(self.identities, PermissionRegistry(PERMISSIONS))

    @property
    def store(self) -> PostgresApprovalStore:
        return PostgresApprovalStore(APP, schema=self.schema, clock=self.clock)

    @property
    def actions(self) -> RegisteredActions:
        return RegisteredActions(
            PostgresActionStore(APP, schema=self.action_schema),
            PermissionRegistry(PERMISSIONS),
            self.checker,
            JsonSchemaActionValidator(),
        )

    @property
    def cases(self) -> OperationCaseService:
        return OperationCaseService(
            PostgresOperationCaseStore(APP, schema=self.case_schema),
            self.checker,
            self.identities,
            clock=self.clock,
        )

    @property
    def transport(self) -> PostgresEventTransport:
        registry = EventTypeRegistry()
        for name in (
            "approval.requested",
            "approval.decided",
            "approval.revoked",
            "approval.expired",
            "policy.denied",
        ):
            registry.register(name, version=1)
        return PostgresEventTransport(
            APP,
            registry,
            PolicyRuntime(policy_id="ch035"),
            schema=self.event_schema,
            lease_seconds=0.5,
            poll_seconds=0.05,
        )

    def provider(self) -> ConfiguredApprovalPolicyProvider:
        return ConfiguredApprovalPolicyProvider(
            tuple(
                ApprovalPolicyBinding(
                    tenant_id=self.identity_id(tenant),
                    action_id="orders.execute",
                    action_version=version,
                    policy=self.policy,
                )
                for tenant in ("tenant_a", "tenant_b")
                for version in (1, 2)
            )
        )

    def service(self, policies: ApprovalPolicyProvider | None = None) -> ApprovalQueue:
        store: ApprovalStore = self.store
        cases: OperationCaseStore = PostgresOperationCaseStore(
            APP, schema=self.case_schema
        )
        actions: ActionRegistry = self.actions
        authority = ApprovalAuthority(
            actions,
            cases,
            self.identities,
            self.checker,
            policies if policies is not None else self.provider(),
        )
        return ApprovalQueue(store, authority, clock=self.clock)

    @property
    def queue(self) -> ApprovalQueue:
        return self.service()

    def _seed(self) -> None:
        identities = self.identities
        for tenant in ("tenant_a", "tenant_b"):
            scope = TenantScope.from_context(self.context(tenant=tenant))
            for actor in ACTORS:
                identities.save_principal(
                    scope,
                    Principal(
                        id=self.identity_id(actor),
                        tenant_id=scope.tenant_id,
                        display=actor,
                    ),
                )
                permissions = self._actor_permissions(actor)
                identities.save_role(
                    scope,
                    Role(
                        id=self.identity_id(f"role_{actor}"),
                        tenant_id=scope.tenant_id,
                        name=actor,
                        permissions=permissions,
                    ),
                )
                self.grant_role(actor, tenant)

    @staticmethod
    def _actor_permissions(actor: str) -> tuple[str, ...]:
        if actor == "admin":
            return PERMISSIONS
        if actor == "requester":
            return (
                "approval.request",
                "approval.read",
                "operation_case.read",
                "operation_case.write",
                "actions.register",
                "orders.execute",
            )
        if actor in ("approver1", "approver2"):
            return (
                "approval.decide",
                "approval.read",
                "operation_case.read",
                "orders.approve",
            )
        return ("approval.read",)

    def grant_role(self, actor: str, tenant: str = "tenant_a") -> None:
        scope = TenantScope.from_context(self.context(actor, tenant))
        self.identities.save_binding(
            scope,
            RoleBinding(
                id=self.identity_id(f"binding_{actor}"),
                tenant_id=scope.tenant_id,
                role_id=self.identity_id(f"role_{actor}"),
                subject_kind="principal",
                subject_id=self.identity_id(actor),
            ),
        )

    def revoke_role(self, actor: str, tenant: str = "tenant_a") -> None:
        scope = TenantScope.from_context(self.context(actor, tenant))
        self.identities.delete_binding(scope, self.identity_id(f"binding_{actor}"))

    def create_case(self, case_id: str = "case1", tenant: str = "tenant_a") -> None:
        self.cases.execute(
            self.context(tenant=tenant),
            CaseCommand(
                id=f"create_{case_id}",
                case_id=case_id,
                expected_version=0,
                details=CaseDetails(
                    domain="orders",
                    type="order",
                    domain_state="NEW",
                    owner=CaseOwner(kind="principal", id=self.identity_id("requester")),
                ),
            ),
        )

    def publish(
        self, version: int = 1, tenant: str = "tenant_a", requires_approval: bool = True
    ) -> ActionDefinition:
        definition = ActionDefinition(
            id="orders.execute",
            version=version,
            tenant_id=self.identity_id(tenant),
            label="Execute order",
            required_permission="orders.execute",
            requires_approval=requires_approval,
            input_schema={
                "type": "object",
                "properties": {"amount": {"type": "integer", "minimum": 1}},
                "required": ["amount"],
                "additionalProperties": False,
            },
        )
        return self.actions.publish(self.context(tenant=tenant), definition)

    @staticmethod
    def submission(
        request_id: str = "approval1",
        case_id: str = "case1",
        command_id: str | None = None,
        version: int = 1,
    ) -> ApprovalSubmission:
        return ApprovalSubmission(
            id=command_id or f"submit_{request_id}",
            request_id=request_id,
            case_id=case_id,
            action=ActionReference(id="orders.execute", version=version),
            input={"amount": 1},
        )

    def submit(
        self,
        request_id: str = "approval1",
        case_id: str = "case1",
        tenant: str = "tenant_a",
        command_id: str | None = None,
    ) -> ApprovalRequest:
        return self.queue.submit(
            self.context(tenant=tenant),
            self.submission(request_id, case_id, command_id),
        )

    @staticmethod
    def command(
        request: ApprovalRequest,
        actor: str = "approver1",
        operation: ApprovalOperation = "APPROVE",
        command_id: str | None = None,
    ) -> ApprovalCommand:
        return ApprovalCommand(
            id=command_id
            or f"{operation.lower()}_{request.id}_{actor}_{request.revision}",
            request_id=request.id,
            expected_revision=request.revision,
            operation=operation,
            reason="Проверено по данным кейса",
        )

    @staticmethod
    def binding(request: ApprovalRequest) -> ApprovalBinding:
        return ApprovalBinding(
            case_id=request.case_id,
            requester=request.requester,
            action=request.definition.reference,
            input_digest=request.input_digest,
        )

    def count(self, table: str) -> int:
        with psycopg.connect(ADMIN) as conn:
            row = conn.execute(
                sql.SQL("SELECT count(*) FROM {}").format(
                    sql.Identifier(self.schema, table)
                )
            ).fetchone()
            assert row is not None
            return int(row[0])

    def worker_env(
        self,
        mode: str,
        command: ApprovalCommand | None = None,
        actor: str = "approver1",
        tenant: str = "tenant_a",
        gate: bool = False,
    ) -> dict[str, str]:
        config = {
            name: getattr(self, name)
            for name in (
                "schema",
                "case_schema",
                "action_schema",
                "event_schema",
                "identity_schema",
            )
        }
        config["clock"] = self.clock.value.isoformat()
        config["policy"] = self.policy.model_dump_json()
        return os.environ.copy() | {
            "CH035_DATABASE": json.dumps(config),
            "CH035_MODE": mode,
            "CH035_ACTOR": actor,
            "CH035_TENANT": tenant,
            "CH035_GATE": "1" if gate else "0",
            "CH035_COMMAND": command.model_dump_json() if command is not None else "",
        }

    @classmethod
    def from_environment(cls) -> ApprovalDatabase:
        config = json.loads(os.environ["CH035_DATABASE"])
        return cls(
            config["schema"],
            config["case_schema"],
            config["action_schema"],
            config["event_schema"],
            config["identity_schema"],
            Clock(datetime.fromisoformat(config["clock"])),
            ApprovalPolicy.model_validate_json(config["policy"]),
        )
