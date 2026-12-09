"""`serve` stays on loopback unless the operator asks for a public bind."""

from typing import TYPE_CHECKING

import pytest
from brain_fabric.domain.scope import TenantScope

from brain_memory.domain.models import MemoryNamespace
from brain_memory.interfaces.cli import bind_host
from brain_memory.interfaces.config import KeyGrant, ServerConfig

if TYPE_CHECKING:
    from pathlib import Path

ANY = "0.0.0.0"  # noqa: S104 - the bind under test


def _config() -> ServerConfig:
    return ServerConfig(
        namespaces={
            "default": MemoryNamespace(
                scope=TenantScope(tenant_id="t"), owner="o", workspace="default"
            )
        },
        keys={
            "owner": KeyGrant(
                credential_ref="owner-hash", grants={"default": ("read",)}
            )
        },
    )


@pytest.mark.parametrize("host", ["127.0.0.1", "::1", "localhost"])
def test_loopback_needs_nothing(tmp_path: Path, host: str) -> None:
    assert bind_host(host, public=False, config=_config(), secrets_dir=tmp_path) == host


def test_public_bind_is_fail_closed(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="--public"):
        bind_host(ANY, public=False, config=_config(), secrets_dir=tmp_path)
    with pytest.raises(ValueError, match="credential"):
        bind_host(ANY, public=True, config=_config(), secrets_dir=tmp_path)
    (tmp_path / "owner-hash").write_text("digest\n")
    assert bind_host(ANY, public=True, config=_config(), secrets_dir=tmp_path)
