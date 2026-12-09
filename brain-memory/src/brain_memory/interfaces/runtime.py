"""Composition root клиентской поставки за неизменёнными портами Memory."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

from brain_fabric.domain.context import BrainContext
from brain_fabric.domain.fault import raise_fault

from brain_memory.application.activity import ActivityMemory
from brain_memory.application.activity_worker import ActivityWorker
from brain_memory.application.claim_search import search_claims
from brain_memory.application.content import ContentMemory
from brain_memory.application.journal import LearningJournal
from brain_memory.application.service import MemoryService
from brain_memory.application.speech import SpeechMemory
from brain_memory.domain.speech import SpeechError
from brain_memory.infrastructure.activity_processing import PostgresActivityQueue
from brain_memory.infrastructure.activity_schema import ready as activity_ready
from brain_memory.infrastructure.activity_store import PostgresActivityLedger
from brain_memory.infrastructure.claim_reader import PostgresClaimReader
from brain_memory.infrastructure.claim_vectors import PostgresClaimVectors
from brain_memory.infrastructure.content_schema import install as content_install
from brain_memory.infrastructure.content_schema import ready as content_ready
from brain_memory.infrastructure.content_store import PostgresContent
from brain_memory.infrastructure.customer_database import CustomerPostgres
from brain_memory.infrastructure.customer_identity import (
    Credentials,
    CustomerPermissions,
)
from brain_memory.infrastructure.journal_transport import JournalTransport
from brain_memory.infrastructure.local_embedding import OllamaEmbedder
from brain_memory.infrastructure.local_model import OllamaMemory
from brain_memory.infrastructure.local_speech import WhisperCpp
from brain_memory.infrastructure.postgres import PostgresMemoryStore
from brain_memory.infrastructure.projection_store import PostgresProjectionStore
from brain_memory.infrastructure.source_ledger import PostgresSourceLedger
from brain_memory.infrastructure.speech_jobs import PostgresSpeech
from brain_memory.infrastructure.transcript_schema import install as speech_install
from brain_memory.infrastructure.transcript_schema import ready as speech_ready

if TYPE_CHECKING:
    from brain_data.application.secrets import SecretStore
    from brain_fabric.application.event_transport import EventTransport
    from brain_fabric.application.identity import PermissionChecker

    from brain_memory.application.learning_ports import SemanticMemory
    from brain_memory.application.ports import Clock, EvidenceVerifier, MemoryStore
    from brain_memory.application.speech_ports import TranscriptionProvider
    from brain_memory.domain.claim_search import ClaimAnswer, ClaimQuery
    from brain_memory.domain.models import MemoryNamespace
    from brain_memory.interfaces.config import ServerConfig


class SystemClock:
    """Системные часы знания; клиент задаёт только время события/действия."""

    def now(self) -> datetime:
        """Возвращает текущее UTC время."""
        return datetime.now(UTC)


@dataclass(frozen=True)
class Access:
    """Авторизованная request-scoped композиция."""

    context: BrainContext
    namespace: MemoryNamespace
    memory: MemoryService
    ledger: PostgresSourceLedger
    can_export: bool
    credential_hash: str | None = None


class CustomerRuntime:
    """Независимая поставка использует то же ядро, что и Brain Engine."""

    def __init__(self, config: ServerConfig, secrets: SecretStore) -> None:
        """Проверяет config отдельно; отсутствие БД отражается readiness, не DDL."""
        self.config = config
        self.scoped = CustomerPostgres(secrets, config.database_ref)
        self.permissions: PermissionChecker = CustomerPermissions(config)
        self.credentials = Credentials(config, secrets)
        self.clock: Clock = SystemClock()
        self.events: EventTransport = JournalTransport(
            secrets, config.database_ref, config.transport_schema
        )
        self.speech_provider: TranscriptionProvider | None = (
            WhisperCpp(config.local_speech) if config.local_speech else None
        )
        self.model: SemanticMemory | None = (
            OllamaMemory(config.local_model) if config.local_model else None
        )

    def initialize(self) -> None:
        """Создаёт аддитивные таблицы явно, до запуска listener."""
        store = PostgresMemoryStore(self.scoped)
        for namespace in self.config.namespaces.values():
            store.initialize(namespace)
            PostgresSourceLedger(self.scoped, namespace, self.permissions).initialize()
            if self.content_enabled(namespace):
                content_install(self.scoped, namespace)
                speech_install(self.scoped, namespace)
            if self.activity_enabled(namespace):
                PostgresActivityLedger(self.scoped, namespace).initialize()

    def access(
        self,
        key_id: str,
        alias: str,
        request_id: str | None = None,
        credential_hash: str | None = None,
    ) -> Access:
        """Строит доверенный контекст; произвольные клиентские scope не принимаются."""
        key = self.config.keys[key_id]
        namespace = self.config.namespaces.get(alias)
        if namespace is None or alias not in key.grants:
            raise_fault("memory.denied", "namespace unavailable")
        scope = namespace.scope
        context = BrainContext(
            **scope.model_dump(),
            actor=f"remnexa.{key_id}",
            operation_id=f"request-{uuid4().hex}",
            trace_id=request_id or uuid4().hex,
        )
        ledger = PostgresSourceLedger(self.scoped, namespace, self.permissions)
        evidence: EvidenceVerifier = ledger
        store: MemoryStore = PostgresMemoryStore(self.scoped)
        return Access(
            context,
            namespace,
            MemoryService(store, self.permissions, evidence, self.clock),
            ledger,
            key.can_export,
            credential_hash or self.credentials.snapshot(key_id),
        )

    def projections(self, access: Access) -> PostgresProjectionStore:
        """Возвращает нормализованный repository текущей области."""
        return PostgresProjectionStore(self.scoped, access.namespace)

    def journal(self, access: Access) -> LearningJournal:
        """Компонует исходники, проекции, модель и существующий transport."""
        return LearningJournal(
            access.memory,
            access.ledger,
            self.projections(access),
            self.events,
            self.model,
            self.clock,
        )

    def ready(self, key_id: str) -> dict[str, object]:
        """Проверяет RLS и таблицы без чтения содержимого источников."""
        self.scoped.verify_role_discipline()
        alias = next(iter(self.config.keys[key_id].grants))
        namespace = self.config.namespaces[alias]
        with self.scoped.connection(namespace.scope) as conn:
            flags = conn.execute(
                "SELECT relname, relrowsecurity, relforcerowsecurity FROM pg_class "
                "WHERE oid IN "
                "('brain_memory_state_v1'::regclass,'remnexa_sources_v1'::regclass,"
                "'brain_memory_projection_v1'::regclass)"
            ).fetchall()
            if len(flags) != 3 or any(not row[1] or not row[2] for row in flags):
                raise_fault("memory.unavailable", "RLS unavailable")
            conn.execute("SELECT generation FROM brain_memory_state_v1 LIMIT 0")
            conn.execute("SELECT revision FROM remnexa_sources_v1 LIMIT 0")
            conn.execute("SELECT identifier FROM brain_memory_projection_v1 LIMIT 0")
        for alias in self.config.keys[key_id].grants:
            current = self.config.namespaces[alias]
            if self.content_enabled(current):
                content_ready(self.scoped, current)
                speech_ready(self.scoped, current)
            if self.activity_enabled(current):
                activity_ready(self.scoped, current)
        speech_status = "unavailable"
        if self.speech_provider is not None:
            try:
                self.speech_provider.identity()
                speech_status = "available"
            except SpeechError:
                pass
        return {
            "status": "ready",
            "storage": "postgresql",
            "schema_version": 1,
            "speech": speech_status,
        }

    def activity_enabled(self, namespace: MemoryNamespace) -> bool:
        """Legacy установка не требует новых таблиц без явной конфигурации."""
        aliases = {
            alias for alias, ns in self.config.namespaces.items() if ns == namespace
        }
        return any(
            aliases.intersection(key.activity) for key in self.config.keys.values()
        )

    def activity(self, access: Access) -> ActivityMemory:
        """Создаёт activity service за отдельными, проверяемыми портами."""
        key_id = access.context.actor.removeprefix("remnexa.")
        key = self.config.keys[key_id]
        alias = next(
            (
                alias
                for alias, ns in self.config.namespaces.items()
                if ns == access.namespace
            ),
            None,
        )
        if alias is None or alias not in key.activity:
            raise_fault("memory.denied", "activity binding unavailable")
        activity_ready(self.scoped, access.namespace)
        return ActivityMemory(
            PostgresActivityLedger(self.scoped, access.namespace),
            access.namespace,
            access.context,
            self.permissions,
            key.activity[alias],
            lambda: self.credentials.check_snapshot(key_id, access.credential_hash),
        )

    def activity_worker(self, access: Access) -> ActivityWorker:
        """Компонует worker за тем же Fabric EventTransport."""
        return ActivityWorker(
            self.activity(access),
            PostgresActivityQueue(self.scoped, access.namespace),
            self.events,
        )

    def require_legacy_archive(self, access: Access) -> None:
        """Не выдаёт неполный v1 export за backup activity установки."""
        # A removed content binding must not make a legacy export look complete.
        persisted_content = False
        with self.scoped.connection(access.namespace.scope) as conn:
            installed = conn.execute(
                "SELECT to_regclass('remnexa_content_budget_v1')"
            ).fetchone()
            if installed and installed[0] is not None:
                persisted_content = (
                    conn.execute(
                        "SELECT 1 FROM remnexa_content_budget_v1 "
                        "WHERE tenant_id=%s AND namespace_key=%s",
                        (access.namespace.scope.tenant_id, access.namespace.key),
                    ).fetchone()
                    is not None
                )
        if (
            persisted_content
            or self.activity_enabled(access.namespace)
            or self.content_enabled(access.namespace)
        ):
            raise_fault(
                "memory.unavailable",
                "activity/content requires archive v2; use PostgreSQL backup",
            )

    def content_enabled(self, namespace: MemoryNamespace) -> bool:
        """Keep the additive content migration opt-in for legacy installations."""
        aliases = {a for a, ns in self.config.namespaces.items() if ns == namespace}
        return any(
            aliases.intersection(key.content) for key in self.config.keys.values()
        )

    def content(self, access: Access) -> ContentMemory:
        """Compose original content behind existing Fabric authorization ports."""
        key_id = access.context.actor.removeprefix("remnexa.")
        key = self.config.keys[key_id]
        alias = next(
            (a for a, ns in self.config.namespaces.items() if ns == access.namespace),
            None,
        )
        if alias is None or alias not in key.content:
            raise_fault("memory.denied", "content binding unavailable")
        content_ready(self.scoped, access.namespace)
        return ContentMemory(
            PostgresContent(self.scoped, access.namespace, key.content[alias]),
            access.namespace,
            access.context,
            self.permissions,
            lambda: self.credentials.check_snapshot(key_id, access.credential_hash),
        )

    def claim_vectors(self, namespace: MemoryNamespace) -> PostgresClaimVectors | None:
        """Vector nominations when a local embedding model is configured."""
        model = self.config.local_model
        if model is None or model.embedding_model is None:
            return None
        return PostgresClaimVectors(
            self.scoped,
            namespace,
            self.scoped.vector_backend(namespace.scope),
            OllamaEmbedder(model),
        )

    def search_claims(self, access: Access, query: ClaimQuery) -> ClaimAnswer:
        """Cited claim search limited to the key's content object binding."""
        content = self.content(access)
        content.authorize("content_read")
        key = self.config.keys[access.context.actor.removeprefix("remnexa.")]
        alias = next(
            a for a, ns in self.config.namespaces.items() if ns == access.namespace
        )
        vectors = self.claim_vectors(access.namespace)
        return search_claims(
            query,
            PostgresClaimReader(self.scoped, access.namespace, key.content[alias]),
            {"vector": vectors} if vectors else None,
        )

    def speech(self, access: Access) -> SpeechMemory:
        """Compose speech jobs through the existing original-content object binding."""
        content = self.content(access)
        speech_ready(self.scoped, access.namespace)
        key = self.config.keys[access.context.actor.removeprefix("remnexa.")]
        alias = next(
            a for a, ns in self.config.namespaces.items() if ns == access.namespace
        )
        return SpeechMemory(
            content,
            PostgresSpeech(self.scoped, access.namespace, key.content[alias]),
            self.speech_provider,
        )
