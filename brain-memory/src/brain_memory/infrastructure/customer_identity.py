"""API credentials и адаптер существующего namespace RBAC к Fabric."""

from __future__ import annotations

import hashlib
import secrets
import threading
import time
from typing import TYPE_CHECKING

from brain_fabric.application.identity import Decision, RbacPermissionChecker
from brain_fabric.domain.fault import raise_fault
from brain_fabric.domain.identity import (
    PermissionRegistry,
    Principal,
    Role,
    RoleBinding,
)
from brain_fabric.infrastructure.identity_store import InMemoryIdentityStore

ACTIONS = (
    "read",
    "write",
    "forget",
    "content_ingest",
    "content_read",
    "content_erase",
    "content_process",
    "activity_ingest",
    "activity_read",
    "activity_identity",
    "activity_process",
    "activity_audit",
    "activity_erase",
)

if TYPE_CHECKING:
    from brain_data.application.secrets import SecretStore
    from brain_fabric.domain.context import BrainContext

    from brain_memory.domain.models import MemoryNamespace
    from brain_memory.interfaces.config import ServerConfig


def canonical_permission(namespace: MemoryNamespace, action: str) -> str:
    """Отображает старый port permission в допустимое имя реестра Fabric."""
    return f"memory.namespace.h_{namespace.key}.{action}"


class CustomerPermissions:
    """Проекция конфигурации в канонический RBAC без второй модели полномочий."""

    def __init__(self, config: ServerConfig) -> None:
        """Строит неизменяемые grants; изменение файла требует перезапуска."""
        registry = PermissionRegistry()
        store = InMemoryIdentityStore()
        self._mapping: dict[str, str] = {}
        for namespace in config.namespaces.values():
            for action in ACTIONS:
                name = canonical_permission(namespace, action)
                registry.register(name)
                self._mapping[f"memory.{action}:{namespace.key}"] = name
        for key_id, key in config.keys.items():
            for alias, actions in key.grants.items():
                namespace = config.namespaces[alias]
                scope = namespace.scope
                actor = f"remnexa.{key_id}"
                role_id = f"{key_id}.{alias}"
                store.save_principal(
                    scope,
                    Principal(
                        id=actor,
                        tenant_id=scope.tenant_id,
                        display=key_id,
                    ),
                )
                store.save_role(
                    scope,
                    Role(
                        id=role_id,
                        tenant_id=scope.tenant_id,
                        name=role_id,
                        permissions=tuple(
                            canonical_permission(namespace, a) for a in actions
                        ),
                    ),
                )
                store.save_binding(
                    scope,
                    RoleBinding(
                        id=role_id,
                        tenant_id=scope.tenant_id,
                        role_id=role_id,
                        subject_kind="principal",
                        subject_id=actor,
                    ),
                )
        self._checker = RbacPermissionChecker(store, registry)

    def check(self, context: BrainContext, permission: str) -> Decision:
        """Сохраняет внешний контракт решения и проверяет право через Fabric."""
        canonical = self._mapping.get(permission)
        if canonical is None:
            raise_fault("memory.denied", "unknown namespace permission")
        decision = self._checker.check(context, canonical)
        return decision.model_copy(update={"permission": permission})


class Credentials:
    """Проверяет digest через SecretStore заново для каждого запроса."""

    def __init__(self, config: ServerConfig, store: SecretStore) -> None:
        """Принимает только доверенную конфигурацию и порт секретов."""
        self._config = config
        self._store = store
        self._windows: dict[str, tuple[float, int]] = {}
        self._lock = threading.Lock()

    def authenticate(self, bearer: str) -> str:
        """Возвращает ID ключа; отсутствующий/отозванный ключ закрыт."""
        key_id, separator, material = bearer.partition(".")
        key = self._config.keys.get(key_id)
        if not separator or key is None or not 40 <= len(material) <= 128:
            raise_fault("memory.denied", "invalid credentials")
        try:
            expected = self._store.get(key.credential_ref)
        except KeyError:
            raise_fault("memory.denied", "invalid credentials")
        digest = hashlib.sha256(bearer.encode()).hexdigest()
        if not secrets.compare_digest(digest, expected):
            raise_fault("memory.denied", "invalid credentials")
        return key_id

    def consume(self, key_id: str) -> None:
        """Ограничивает запросы по ключу; окно процесса не является billing."""
        now = time.monotonic()
        with self._lock:
            start, count = self._windows.get(key_id, (now, 0))
            if now - start >= 60:
                start, count = now, 0
            if count >= self._config.requests_per_minute:
                raise_fault("memory.limit", "request budget exceeded")
            self._windows[key_id] = (start, count + 1)

    def snapshot(self, key_id: str) -> str:
        """Читает digest для внутреннего оператора; значение никогда не выводится."""
        key = self._config.keys.get(key_id)
        if key is None:
            raise_fault("memory.denied", "unknown credential")
        try:
            return self._store.get(key.credential_ref)
        except KeyError:
            raise_fault("memory.denied", "credential revoked")

    def check_snapshot(self, key_id: str, fingerprint: str | None) -> None:
        """Отзыв или ротация во время операции не разрешает выдачу ответа."""
        if fingerprint is None or not secrets.compare_digest(
            self.snapshot(key_id), fingerprint
        ):
            raise_fault("memory.denied", "credential changed")
