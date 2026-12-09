from __future__ import annotations

import base64
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import psycopg
from fastapi.testclient import TestClient
from psycopg import sql

from brain_memory.domain.activity import ObjectRef
from brain_memory.domain.content import (
    CHUNK_BYTES,
    AssetInput,
    AssetStatus,
    ChunkInput,
    ContentBinding,
    MessageInput,
    digest,
)
from brain_memory.domain.models import MemoryNamespace
from brain_memory.infrastructure.content_schema import TABLES
from brain_memory.infrastructure.transcript_schema import TABLES as SPEECH_TABLES
from brain_memory.interfaces.cli import issue_key
from brain_memory.interfaces.config import Action, KeyGrant, ServerConfig
from brain_memory.interfaces.http import create_app
from tests.customer_support import Customer

if TYPE_CHECKING:
    from pathlib import Path

    from brain_memory.application.content_ports import ContentStore

NOW = datetime(2026, 10, 22, 12, tzinfo=UTC)
DOCUMENT = ObjectRef(kind="document", identifier="brief")
CONVERSATION = ObjectRef(kind="conversation", identifier="team")
BINDING = ContentBinding(producer="project", all_objects=True)


class ContentCustomer(Customer):
    def __init__(self, directory: Path) -> None:
        super().__init__(directory)
        keys = dict(self.config.keys)
        namespaces = dict(self.config.namespaces)
        namespaces["private"] = MemoryNamespace(
            scope=self.scope, owner="alice", workspace="private"
        )
        actions: tuple[Action, ...] = (
            "read",
            "write",
            "forget",
            "content_ingest",
            "content_read",
            "content_erase",
            "content_process",
        )
        keys["owner"] = KeyGrant(
            credential_ref="owner-hash",
            grants={"work": actions, "private": actions},
            content={"work": BINDING, "private": BINDING},
            can_export=True,
        )
        keys["other"] = KeyGrant(
            credential_ref="other-hash",
            grants={"other": actions},
            content={"other": BINDING},
        )
        keys["limited"] = KeyGrant(
            credential_ref="limited-hash",
            grants={"work": ("content_read",)},
            content={"work": ContentBinding(objects=(DOCUMENT,))},
        )
        keys["foreign"] = KeyGrant(
            credential_ref="foreign-hash",
            grants={"work": actions},
            content={"work": ContentBinding(producer="different", all_objects=True)},
        )
        self.config = ServerConfig.model_validate(
            self.config.model_copy(
                update={"keys": keys, "namespaces": namespaces}
            ).model_dump()
        )
        (directory / "config.json").write_text(self.config.model_dump_json())
        for key in ("limited", "foreign"):
            issue_key(directory, key, directory / (key + ".token"))
        self.runtime = self.restart()
        self.runtime.initialize()
        self.access = self.runtime.access("owner", "work")
        self.memory = self.runtime.content(self.access)
        self.port: ContentStore = self.memory.store
        self.client = TestClient(create_app(self.runtime))

    def cleanup(self) -> None:
        with psycopg.connect("postgresql://localhost:5432/fabric") as admin:
            for table in (*TABLES, *SPEECH_TABLES):
                admin.execute(
                    sql.SQL("DELETE FROM {} WHERE tenant_id=ANY(%s)").format(
                        sql.Identifier(table)
                    ),
                    (
                        [
                            self.scope.tenant_id,
                            self.config.namespaces["other"].scope.tenant_id,
                        ],
                    ),
                )
        super().cleanup()


def manifest(data: bytes, objects: tuple[ObjectRef, ...] = (DOCUMENT,)) -> AssetInput:
    return AssetInput(
        media_type="text/plain",
        size=len(data),
        sha256=digest(data),
        captured_at=NOW,
        objects=objects,
    )


def chunk(data: bytes) -> ChunkInput:
    return ChunkInput(data_base64=base64.b64encode(data).decode(), sha256=digest(data))


def complete(
    customer: ContentCustomer,
    identifier: str = "doc",
    text: bytes = b"A source original.",
    objects: tuple[ObjectRef, ...] = (DOCUMENT,),
) -> AssetStatus:
    customer.memory.begin(identifier, manifest(text, objects))
    for index, start in enumerate(range(0, len(text), CHUNK_BYTES)):
        customer.memory.upload(
            identifier, index, chunk(text[start : start + CHUNK_BYTES])
        )
    return customer.memory.finalize(identifier)


def message(**updates: object) -> MessageInput:
    return MessageInput.model_validate(
        {
            "conversation_id": "team",
            "thread_id": "planning",
            "revision": 1,
            "actor_kind": "human",
            "author": "alice-account",
            "participants": ("alice-account", "agent"),
            "recipients": ("agent",),
            "sent_at": NOW,
            "text": "We agreed to deliver Friday.",
            "objects": (CONVERSATION, DOCUMENT),
            **updates,
        }
    )
