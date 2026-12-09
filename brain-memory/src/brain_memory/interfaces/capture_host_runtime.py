"""Composition root локального клиентского примера поверх существующего Memory."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from brain_data.infrastructure.secret_store import FileSecretStore
from brain_fabric.domain.fault import raise_fault

from brain_memory.application.capture_host import CaptureHost
from brain_memory.domain.activity import IdentityLink
from brain_memory.domain.capture_host import HostConfig, HostTask
from brain_memory.infrastructure.capture_host_store import PostgresCaptureHost
from brain_memory.interfaces.config import load_config
from brain_memory.interfaces.runtime import CustomerRuntime

if TYPE_CHECKING:
    from pathlib import Path

    from brain_memory.application.activity import ActivityMemory
    from brain_memory.interfaces.runtime import Access


class CaptureHostRuntime:
    """Host credentials не передаются UI и проверяются перед каждым relay/read."""

    def __init__(self, directory: Path) -> None:
        """Читает явную private конфигурацию; не изменяет существующую установку."""
        self.directory = directory
        self.config = HostConfig.model_validate_json(
            (directory / "host.json").read_bytes()
        )
        self.memory_runtime = CustomerRuntime(
            load_config(directory / "config.json"),
            FileSecretStore(directory / "secrets"),
        )
        namespace = self.memory_runtime.config.namespaces[self.config.namespace]
        self.store = PostgresCaptureHost(self.memory_runtime.scoped, namespace)
        self.service = CaptureHost(self.config, self.store, self.memory)

    def access(self, key_id: str) -> Access:
        """Разрешённые key alias задаёт оператор, не request data."""
        token = (self.directory / (key_id + ".token")).read_text().strip()
        authenticated = self.memory_runtime.credentials.authenticate(token)
        if authenticated != key_id:
            raise_fault("memory.denied", "host credential binding mismatch")
        return self.memory_runtime.access(
            key_id,
            self.config.namespace,
            credential_hash=hashlib.sha256(token.encode()).hexdigest(),
        )

    def memory(self, key_id: str) -> ActivityMemory:
        """Использует те же application services, что и публичный activity REST."""
        return self.memory_runtime.activity(self.access(key_id))

    def initialize(self) -> None:
        """Инициализирует synthetic задачи и доверенный session directory явно."""
        self.memory_runtime.initialize()
        members = tuple(self.config.members)
        self.store.initialize(
            (
                HostTask(
                    identifier="release-notes",
                    title="Prepare release notes",
                    assignee=members[0],
                ),
                HostTask(
                    identifier="onboarding",
                    title="Review customer onboarding",
                    assignee=members[-1],
                ),
                HostTask(
                    identifier="quality-check",
                    title="Verify the deployment checklist",
                    assignee=members[0],
                ),
            )
        )
        operator = self.memory(self.config.operator_key)
        producer_keys = [self.config.backend_key, self.config.browser_key]
        if self.config.extension_key is not None:
            producer_keys.append(self.config.extension_key)
        for key in producer_keys:
            producer = self.memory(key).binding.producer
            if producer is None:
                raise_fault("memory.invalid", "host producer missing")
            if key in {self.config.browser_key, self.config.extension_key} and (
                producer.origin != "browser" or not producer.trusted_host_session
            ):
                raise_fault(
                    "memory.invalid",
                    "browser requires explicit trusted host session policy",
                )
            for member in self.config.members.values():
                operator.link(
                    IdentityLink(
                        producer=producer.identifier,
                        account_id=member.account_id,
                        version=1,
                        person_id=member.person_id,
                        valid_from=datetime(2020, 1, 1, tzinfo=UTC),
                    )
                )

    def process(self) -> dict[str, int]:
        """Реле и Memory worker исполняются независимо от ответа business-save."""
        delivered = self.service.relay()
        worker = self.memory_runtime.activity_worker(
            self.access(self.config.operator_key)
        )
        published = worker.publish_pending()
        processed = 0
        for _ in range(100):
            if worker.process_once() is None:
                break
            processed += 1
        return {
            "host_delivered": delivered,
            "published": published,
            "processed": processed,
            "pending_host": len(self.store.pending()),
        }
