"""Identity-модели RBAC (capability identity-rbac, CH-021).

Канонические tenant-скоуп сущности полномочий: принципал, команда, роль,
назначение роли, членство и маппинг внешнего субъекта. Все модели frozen и
несут ``tenant_id`` — сущности одного арендатора невидимы из другого
(принуждение хранилища — FORCE RLS, прецедент CH-002).

Права — строки из явного реестра (:class:`PermissionRegistry`): неизвестное
право не назначается и не проверяется молча (``identity.unknown_permission``)
— опечатка в имени права видима, а не становится тихой дырой.
"""

import re
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from brain_fabric.domain.fault import raise_fault
from brain_fabric.domain.provenance import BrainProvenance

type BindingSubjectKind = Literal["principal", "team"]

PERMISSION_PATTERN = re.compile(r"^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)+$")


class Principal(BaseModel):
    """Пользователь платформы (субъект полномочий).

    ``external_subject`` — идентификатор во внешнем IdP; канонический маппинг
    ведётся отдельной аудируемой записью :class:`ExternalSubjectMapping`.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    id: str = Field(min_length=1)
    tenant_id: str = Field(min_length=1)
    display: str = Field(min_length=1)
    external_subject: str | None = None


class Team(BaseModel):
    """Команда арендатора: роли команды действуют на её участников."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    id: str = Field(min_length=1)
    tenant_id: str = Field(min_length=1)
    display: str = Field(min_length=1)


class Role(BaseModel):
    """Роль: имя + плоский набор прав из реестра.

    Ни иерархий, ни wildcard (design CH-021 п.3): implicit-механизмы
    расширяют полномочия незаметно для аудита.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    id: str = Field(min_length=1)
    tenant_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    permissions: tuple[str, ...] = ()


class RoleBinding(BaseModel):
    """Назначение роли субъекту: принципалу напрямую либо команде."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    id: str = Field(min_length=1)
    tenant_id: str = Field(min_length=1)
    role_id: str = Field(min_length=1)
    subject_kind: BindingSubjectKind
    subject_id: str = Field(min_length=1)


class Membership(BaseModel):
    """Членство принципала в команде: несёт на участника роли команды."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    id: str = Field(min_length=1)
    tenant_id: str = Field(min_length=1)
    team_id: str = Field(min_length=1)
    principal_id: str = Field(min_length=1)


class ExternalSubjectMapping(BaseModel):
    """Маппинг внешнего субъекта IdP на принципала (локальный справочник).

    Создание маппинга — аудируемая операция; провенанс обязателен: внешняя
    система не источник истины о полномочиях (design CH-021 п.5).
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    id: str = Field(min_length=1)
    tenant_id: str = Field(min_length=1)
    external_subject: str = Field(min_length=1)
    principal_id: str = Field(min_length=1)
    provenance: BrainProvenance


class PermissionRegistry:
    """Явный реестр прав: право существует, только если зарегистрировано.

    Форма права — точечно-разделённые lowercase-сегменты
    (``family.action``, например ``orders.approve``); произвольная строка
    правом не является. Проверка неизвестного права — отказ
    (``identity.unknown_permission``), не молчаливый deny.
    """

    def __init__(self, permissions: tuple[str, ...] = ()) -> None:
        """Регистрирует начальный набор прав с валидацией формы.

        Raises:
            FaultError: ``identity.unknown_permission`` — право невалидной
                формы.
        """
        self._permissions: set[str] = set()
        for permission in permissions:
            self.register(permission)

    def register(self, permission: str) -> None:
        """Регистрирует право; невалидная форма отвергается.

        Raises:
            FaultError: ``identity.unknown_permission`` — право невалидной
                формы (право, которое невозможно проверить, нельзя и
                зарегистрировать).
        """
        if PERMISSION_PATTERN.fullmatch(permission) is None:
            raise_fault(
                "identity.unknown_permission",
                f"право {permission!r} невалидной формы — ожидается"
                " 'family.action' из lowercase-сегментов",
            )
        self._permissions.add(permission)

    def is_registered(self, permission: str) -> bool:
        """Возвращает True, если право зарегистрировано в реестре."""
        return permission in self._permissions

    def require(self, permission: str) -> str:
        """Возвращает право, если оно существует в реестре.

        Raises:
            FaultError: ``identity.unknown_permission`` — право неизвестно
                реестру.
        """
        if permission not in self._permissions:
            raise_fault(
                "identity.unknown_permission",
                f"право {permission!r} отсутствует в реестре прав",
            )
        return permission

    @property
    def registered(self) -> frozenset[str]:
        """Зарегистрированные права (снимок)."""
        return frozenset(self._permissions)
