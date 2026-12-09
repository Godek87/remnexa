from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

import psycopg
from fastapi.testclient import TestClient
from psycopg import sql

from brain_memory.domain.activity import (
    ActivityBinding,
    ActivityData,
    ActivityInput,
    ActivityQuery,
    ActivityVisibility,
    IdentityLink,
    ObjectRef,
    ProducerPolicy,
)
from brain_memory.domain.models import MemoryNamespace
from brain_memory.infrastructure.activity_schema import ALL_TABLES as TABLES
from brain_memory.interfaces.cli import issue_key
from brain_memory.interfaces.config import Action, KeyGrant, ServerConfig
from brain_memory.interfaces.http import create_app
from tests.customer_support import Customer

if TYPE_CHECKING:
    from pathlib import Path

    import httpx

ALL = ActivityVisibility(all_persons=True, all_objects=True)
NOW = datetime(2026, 10, 22, 10, tzinfo=UTC)
TASK = ObjectRef(kind="task", identifier="task-1")
BACKEND = ProducerPolicy(
    identifier="project-backend",
    origin="backend",
    version="policy-1",
    event_types=(
        "business.record_updated",
        "business.operation_failed",
        "task.completed",
        "task.reopened",
    ),
    fields=("label", "detail", "field", "before", "after"),
)
BROWSER = ProducerPolicy(
    identifier="project-browser",
    origin="browser",
    version="policy-1",
    event_types=("ui.page_viewed", "ui.element_activated"),
    fields=("label", "route"),
)


class ActivityCustomer(Customer):
    def __init__(self, directory: Path) -> None:
        super().__init__(directory)
        self.config = self._activity_config()
        (self.directory / "config.json").write_text(self.config.model_dump_json())
        for key in ("operator", "producer", "browser", "viewer", "auditor", "otherop"):
            issue_key(self.directory, key, self.directory / (key + ".token"))
        self.runtime = self.restart()
        self.runtime.initialize()
        self.client = TestClient(create_app(self.runtime))
        self.access = self.runtime.access("operator", "work")
        self.memory = self.runtime.activity(self.access)
        self.worker = self.runtime.activity_worker(self.access)

    def _activity_config(self) -> ServerConfig:
        full: tuple[Action, ...] = (
            "read",
            "write",
            "forget",
            "activity_ingest",
            "activity_read",
            "activity_process",
            "activity_identity",
            "activity_audit",
            "activity_erase",
        )
        namespaces = dict(self.config.namespaces)
        namespaces["private"] = MemoryNamespace(
            scope=self.scope, owner="alice", workspace="private"
        )
        keys = dict(self.config.keys)
        keys.update(
            {
                "operator": KeyGrant(
                    credential_ref="operator-hash",
                    grants={"work": full, "private": full},
                    can_export=True,
                    activity={
                        a: ActivityBinding(producer=BACKEND, visibility=ALL)
                        for a in ("work", "private")
                    },
                ),
                "producer": KeyGrant(
                    credential_ref="producer-hash",
                    grants={"work": ("activity_ingest",)},
                    activity={"work": ActivityBinding(producer=BACKEND)},
                ),
                "browser": KeyGrant(
                    credential_ref="browser-hash",
                    grants={"work": ("activity_ingest",)},
                    activity={"work": ActivityBinding(producer=BROWSER)},
                ),
                "viewer": KeyGrant(
                    credential_ref="viewer-hash",
                    grants={"work": ("activity_read",)},
                    activity={
                        "work": ActivityBinding(
                            visibility=ActivityVisibility(
                                person_ids=("alice",), objects=(TASK,)
                            )
                        )
                    },
                ),
                "auditor": KeyGrant(
                    credential_ref="auditor-hash",
                    grants={"work": ("activity_read",)},
                    activity={"work": ActivityBinding(visibility=ALL)},
                ),
                "otherop": KeyGrant(
                    credential_ref="otherop-hash",
                    grants={"other": full},
                    activity={
                        "other": ActivityBinding(producer=BACKEND, visibility=ALL)
                    },
                ),
            }
        )
        # Validate the final shape rather than bypassing validators with model_copy.
        return ServerConfig.model_validate(
            {
                **self.config.model_dump(),
                "namespaces": namespaces,
                "keys": keys,
                "local_model": None,
            }
        )

    def call(
        self, method: str, path: str, body: object = None, key: str = "operator"
    ) -> httpx.Response:
        return super().call(method, path, body, key)

    def send(self, event: ActivityInput, key: str = "producer") -> dict[str, object]:
        response = self.call(
            "POST", "/activity/batch", {"events": [event.model_dump(mode="json")]}, key
        )
        assert response.status_code == 200, response.text
        result: dict[str, object] = response.json()[0]
        return result

    def identity(self, person: str | None = "alice", version: int = 1) -> IdentityLink:
        link = IdentityLink(
            producer=BACKEND.identifier,
            account_id="employee-7",
            version=version,
            person_id=person,
            valid_from=datetime(2020, 1, 1, tzinfo=UTC),
        )
        response = self.call(
            "PUT", "/activity/identities", link.model_dump(mode="json")
        )
        assert response.status_code == 200, response.text
        return link

    def cleanup(self) -> None:
        with psycopg.connect("postgresql://localhost:5432/fabric") as admin:
            for table in TABLES:
                for tenant in (
                    self.scope.tenant_id,
                    self.config.namespaces["other"].scope.tenant_id,
                ):
                    admin.execute(
                        sql.SQL("DELETE FROM {} WHERE tenant_id=%s").format(
                            sql.Identifier(table)
                        ),
                        (tenant,),
                    )
        super().cleanup()


def event(
    number: int,
    *,
    person: str | None = "employee-7",
    objects: tuple[ObjectRef, ...] = (TASK,),
) -> ActivityInput:
    return ActivityInput(
        event_id=f"event-{number}",
        event_type="business.record_updated",
        occurred_at=NOW,
        account_id=person,
        stream_id="stream-one",
        sequence=number,
        objects=objects,
        operation_id="save-task",
        correlation_id="flow-17",
        data=ActivityData(field="status", before="open", after="complete"),
    )


def query(limit: int = 50) -> ActivityQuery:
    return ActivityQuery(
        start=datetime(2020, 1, 1, tzinfo=UTC),
        end=datetime(2030, 1, 1, tzinfo=UTC),
        known_at=datetime(2030, 1, 1, tzinfo=UTC),
        limit=limit,
    )
