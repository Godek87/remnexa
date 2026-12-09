from __future__ import annotations

# ruff: noqa: S603 -- All child commands use sys.executable and fixed project modules.
import hashlib
import json
import socket
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

import httpx
import pytest
from brain_data.infrastructure.secret_store import FileSecretStore
from brain_fabric.domain.fault import FaultError
from pydantic import ValidationError

from brain_memory.domain.content import (
    CHUNK_BYTES,
    NAMESPACE_BYTES,
    PART_BYTES,
    ContentQuote,
    TextPart,
)
from brain_memory.domain.models import EvidenceRef
from brain_memory.infrastructure.content_schema import TABLES, ready
from brain_memory.infrastructure.content_store import PostgresContent
from brain_memory.interfaces.runtime import CustomerRuntime
from tests.content_support import (
    DOCUMENT,
    NOW,
    ContentCustomer,
    chunk,
    complete,
    manifest,
    message,
)


@pytest.fixture
def content(tmp_path: Path) -> Iterator[ContentCustomer]:
    customer = ContentCustomer(tmp_path / "content")
    try:
        yield customer
    finally:
        customer.cleanup()


def test_c01_resumable_integrity(content: ContentCustomer) -> None:
    data = b"A" * CHUNK_BYTES + b"B" * CHUNK_BYTES + b"end"
    memory = content.memory
    memory.begin("upload", manifest(data))
    memory.upload("upload", 2, chunk(data[2 * CHUNK_BYTES :]))
    with pytest.raises(FaultError, match="incomplete"):
        memory.finalize("upload")
    assert memory.status("upload").evidence is None
    with pytest.raises(FaultError):
        memory.chunk("upload", 2)
    restarted = content.restart().content(content.restart().access("owner", "work"))
    with ThreadPoolExecutor(max_workers=2) as pool:
        list(
            pool.map(
                lambda _: restarted.upload("upload", 0, chunk(data[:CHUNK_BYTES])),
                range(2),
            )
        )
    assert restarted.status("upload").received == (0, 2)
    with pytest.raises(FaultError):
        restarted.upload("upload", 0, chunk(b"C" * CHUNK_BYTES))
    with pytest.raises(FaultError):
        restarted.upload(
            "upload",
            1,
            chunk(data[:CHUNK_BYTES]).model_copy(update={"sha256": "0" * 64}),
        )
    restarted.upload("upload", 1, chunk(data[CHUNK_BYTES : 2 * CHUNK_BYTES]))
    ready_asset = restarted.finalize("upload")
    assert ready_asset == restarted.finalize("upload")
    assert b"".join(restarted.chunk("upload", n) for n in range(3)) == data
    memory.begin("bad-hash", manifest(b"wrong"))
    memory.upload("bad-hash", 0, chunk(b"other"))
    with pytest.raises(FaultError, match="checksum"):
        memory.finalize("bad-hash")
    assert memory.status("bad-hash").state == "uploading"
    with content.runtime.scoped.connection(content.scope) as conn:
        assert conn.execute(
            (
                "SELECT count(*) FROM remnexa_text_parts_v1 WHERE tenant_id=%s "
                "AND identifier='bad-hash'"
            ),
            (content.scope.tenant_id,),
        ).fetchone() == (0,)


def test_c02_unicode_manifest_and_quotes(content: ContentCustomer) -> None:
    text = (
        "Decision. \U0001f916 \u6f22\u5b57 \u00e9 e\u0301 "
        "\u041f\u0440\u0438\u0432\u0435\u0442.\n" * 13000
    ) + "Final sentence."
    data = text.encode()
    status = complete(content, text=data)
    assert len(data) > 400000
    assert status.evidence is not None
    parts: list[TextPart] = []
    after = -1
    while page := content.memory.parts("doc", after):
        parts.extend(page)
        after = page[-1].index
    covered = 0
    for part in parts:
        assert part.text == text[part.start : part.end]
        assert len(part.text.encode()) <= PART_BYTES
        assert part.sha256 == hashlib.sha256(part.text.encode()).hexdigest()
        assert part.start <= covered
        covered = part.end
    assert covered == len(text)
    start = parts[1].end - 20
    quote = ContentQuote(
        source=status.evidence,
        start=start,
        end=start + 2000,
        quote=text[start : start + 2000],
    )
    assert content.memory.quote(quote)
    assert not content.memory.quote(quote.model_copy(update={"quote": "x" * 2000}))
    assert content.memory.parts("doc", -1) == content.restart().content(
        content.restart().access("owner", "work")
    ).parts("doc", -1)
    recovered = b"".join(
        content.memory.chunk("doc", i) for i in range(status.manifest.chunk_count)
    )
    assert recovered == data


def test_c03_message_revisions(content: ContentCustomer) -> None:
    asset = complete(content)
    assert asset.evidence is not None
    first = content.memory.message("m1", message(attachments=(asset.evidence,)))
    second = content.memory.message(
        "m1",
        message(
            revision=2,
            edited_at=NOW + timedelta(seconds=1),
            text="We agreed Monday.",
            attachments=(asset.evidence,),
        ),
    )
    assert first.payload.text is not None
    assert first != second
    assert content.memory.message("m1", first.payload) == first
    assert content.memory.read_message("m1", 1) == first
    assert content.memory.verify(first.evidence) == "current"
    assert content.memory.quote(
        ContentQuote(
            source=first.evidence,
            start=0,
            end=len(first.payload.text),
            quote=first.payload.text,
        )
    )
    with pytest.raises(FaultError):
        content.memory.message(
            "m1", message(revision=4, edited_at=NOW + timedelta(seconds=2))
        )
    foreign = content.runtime.content(content.runtime.access("foreign", "work"))
    with pytest.raises(FaultError):
        foreign.message("m1", first.payload)
    content.memory.begin("pending", manifest(b"pending"))
    incomplete = EvidenceRef(
        source="remnexa-asset",
        ref="pending",
        revision="1",
        sha256=manifest(b"pending").sha256,
    )
    with pytest.raises(FaultError):
        content.memory.message("m2", message(text=None, text_asset=incomplete))
    parent = content.memory.message(
        "large", message(text=None, text_asset=asset.evidence, actor_kind="tool")
    )
    assert content.memory.quote(
        ContentQuote(source=parent.evidence, start=0, end=1, quote="A")
    )
    with pytest.raises(ValidationError):
        message(person_id="alice")
    assert parent.identity_basis == "source_reported"


def test_c04_authority_rls_and_revocation(content: ContentCustomer) -> None:
    status = complete(content)
    original = content.memory.message("private-message", message())
    assert status.evidence is not None
    limited = content.runtime.content(content.runtime.access("limited", "work"))
    assert limited.status("doc").state == "ready"
    with pytest.raises(FaultError):
        limited.read_message("private-message", 1)
    assert limited.verify(original.evidence) == "denied"
    for alias, key in (("private", "owner"), ("other", "other")):
        foreign = content.runtime.content(content.runtime.access(key, alias))
        with pytest.raises(FaultError):
            foreign.chunk("doc", 0)
        assert foreign.verify(status.evidence) == "denied"
    assert content.call("GET", "/content/assets/doc", key="reader").status_code == 403
    with content.runtime.scoped.connection(
        content.config.namespaces["other"].scope
    ) as conn:
        assert conn.execute(
            "SELECT count(*) FROM remnexa_asset_chunks_v1 WHERE tenant_id=%s",
            (content.scope.tenant_id,),
        ).fetchone() == (0,)
        flags = conn.execute(
            (
                "SELECT relrowsecurity,relforcerowsecurity FROM pg_class WHERE "
                "relname=ANY(%s)"
            ),
            (list(TABLES),),
        ).fetchall()
        assert len(flags) == len(TABLES) and all(a and b for a, b in flags)
    (content.directory / "secrets/limited-hash").unlink()
    with pytest.raises(FaultError):
        limited.status("doc")


def test_c05_erasure_is_transitive(content: ContentCustomer) -> None:
    asset = complete(content)
    assert asset.evidence is not None
    first = content.memory.message("m1", message(text=None, text_asset=asset.evidence))
    content.memory.message(
        "m1",
        message(
            revision=2,
            edited_at=NOW + timedelta(seconds=1),
            attachments=(asset.evidence,),
        ),
    )
    content.memory.erase("asset", "doc")
    content.memory.erase("asset", "doc")
    restarted = content.restart().content(content.restart().access("owner", "work"))
    assert restarted.verify(first.evidence) == "denied"
    with pytest.raises(FaultError):
        restarted.begin("doc", manifest(b"A source original."))
    with pytest.raises(FaultError):
        restarted.message(
            "m1", message(revision=3, edited_at=NOW + timedelta(seconds=2))
        )
    assert restarted.store.pending() == ()
    with content.runtime.scoped.connection(content.scope) as conn:
        for table in (
            "remnexa_asset_chunks_v1",
            "remnexa_text_parts_v1",
            "remnexa_message_revisions_v1",
            "remnexa_message_assets_v1",
        ):
            from psycopg import sql

            assert conn.execute(
                sql.SQL("SELECT count(*) FROM {} WHERE tenant_id=%s").format(
                    sql.Identifier(table)
                ),
                (content.scope.tenant_id,),
            ).fetchone() == (0,)
        assert conn.execute(
            "SELECT reserved FROM remnexa_content_budget_v1 WHERE tenant_id=%s",
            (content.scope.tenant_id,),
        ).fetchone() == (0,)
    # Direct message erasure preserves a separately retained original attachment.
    fresh = complete(content, "independent")
    content.memory.message("m2", message(attachments=(fresh.evidence,)))
    content.memory.erase("message", "m2")
    assert content.memory.status("independent").state == "ready"


def test_c06_crash_pointer_and_finalization(
    content: ContentCustomer, monkeypatch: pytest.MonkeyPatch
) -> None:
    original_intent = PostgresContent._intent

    def fail_before_commit(*args: object, **kwargs: object) -> None:
        raise RuntimeError("injected transaction failure")

    content.memory.begin("atomic", manifest(b"Atomic original."))
    content.memory.upload("atomic", 0, chunk(b"Atomic original."))
    with monkeypatch.context() as patch:
        patch.setattr(PostgresContent, "_intent", fail_before_commit)
        with pytest.raises(RuntimeError):
            content.memory.finalize("atomic")
    assert content.memory.status("atomic").state == "uploading"
    assert PostgresContent._intent is original_intent
    content.memory.finalize("atomic")
    event = content.port.pending()[0]
    assert "Atomic original." not in event.model_dump_json()
    with monkeypatch.context() as patch:
        patch.setattr(PostgresContent, "published", fail_before_commit)
        with pytest.raises(RuntimeError):
            content.memory.publish(content.runtime.events)
    assert content.memory.publish(content.runtime.events) == 1
    topic = "memory-content-" + content.access.namespace.key
    delivery = content.runtime.events.receive(content.scope, topic, "stage3-test")
    assert delivery is not None and delivery.event == event
    content.runtime.events.acknowledge(content.scope, delivery)
    assert content.runtime.events.receive(content.scope, topic, "stage3-test") is None


def test_c07_boundaries_and_compatibility(content: ContentCustomer) -> None:
    bad = b"invalid \xff utf8"
    content.memory.begin("invalid", manifest(bad))
    content.memory.upload("invalid", 0, chunk(bad))
    with pytest.raises(FaultError):
        content.memory.finalize("invalid")
    assert content.memory.status("invalid").state == "uploading"
    opaque = manifest(b"\xffopaque").model_copy(
        update={"media_type": "application/octet-stream"}
    )
    content.memory.begin("opaque", opaque)
    content.memory.upload("opaque", 0, chunk(b"\xffopaque"))
    assert content.memory.finalize("opaque").processing == "unavailable"
    assert content.memory.parts("opaque", -1) == ()
    content.memory.begin(
        "false-pdf",
        manifest(b"not a pdf").model_copy(update={"media_type": "application/pdf"}),
    )
    content.memory.upload("false-pdf", 0, chunk(b"not a pdf"))
    with pytest.raises(FaultError):
        content.memory.finalize("false-pdf")
    without_bindings = content.config.model_copy(
        update={
            "keys": {
                name: key.model_copy(update={"content": {}})
                for name, key in content.config.keys.items()
            }
        }
    )
    downgraded = CustomerRuntime(
        without_bindings, FileSecretStore(content.directory / "secrets")
    )
    assert not downgraded.content_enabled(content.access.namespace)
    with pytest.raises(FaultError):
        downgraded.require_legacy_archive(downgraded.access("owner", "work"))

    assert (
        content.call(
            "POST",
            "/content/quotes/verify",
            {"source": {}, "start": 0, "end": 1, "quote": "a"},
        ).status_code
        == 422
    )
    assert content.source("legacy", "legacy source").payload.text == "legacy source"
    with pytest.raises(FaultError):
        content.runtime.require_legacy_archive(content.access)
    with content.runtime.scoped.connection(content.scope) as conn:
        conn.execute(
            "UPDATE remnexa_content_budget_v1 SET reserved=%s WHERE tenant_id=%s",
            (NAMESPACE_BYTES, content.scope.tenant_id),
        )
    with pytest.raises(FaultError):
        content.memory.begin("over-quota", manifest(b"exceeds"))
    with content.runtime.scoped.connection(content.scope) as conn:
        conn.execute(
            (
                "UPDATE remnexa_content_schema_v1 SET checksum='wrong' WHERE "
                "tenant_id=%s"
            ),
            (content.scope.tenant_id,),
        )
    with pytest.raises(FaultError):
        ready(content.runtime.scoped, content.access.namespace)


def test_c07_real_http_client(content: ContentCustomer, tmp_path: Path) -> None:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    server = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "brain_memory.interfaces.cli",
            "serve",
            "--directory",
            str(content.directory),
            "--port",
            str(port),
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        base = f"http://127.0.0.1:{port}"
        for _ in range(100):
            try:
                if httpx.get(base + "/health/live", timeout=0.2).status_code == 200:
                    break
            except httpx.HTTPError:
                pass
            time.sleep(0.05)
        else:
            pytest.fail("isolated HTTP server did not start")
        source = tmp_path / "document.txt"
        data = ("Customer requirement \U0001f916.\n" * 8000).encode()
        source.write_bytes(data)
        receipt = tmp_path / "receipt.json"
        command = [
            sys.executable,
            "-m",
            "brain_memory.interfaces.content_client",
            "upload",
            "--endpoint",
            base + "/v1/namespaces/work/content",
            "--key-file",
            str(content.directory / "owner.token"),
            "--file",
            str(source),
            "--receipt",
            str(receipt),
            "--object-id",
            DOCUMENT.identifier,
        ]
        first = subprocess.run(
            command, capture_output=True, text=True, timeout=60, check=True
        )
        again = subprocess.run(
            command, capture_output=True, text=True, timeout=60, check=True
        )
        assert json.loads(first.stdout) == json.loads(again.stdout)
        identifier = json.loads(first.stdout)["identifier"]
        output = tmp_path / "recovered.txt"
        subprocess.run(
            [
                sys.executable,
                "-m",
                "brain_memory.interfaces.content_client",
                "download",
                "--endpoint",
                base + "/v1/namespaces/work/content",
                "--key-file",
                str(content.directory / "owner.token"),
                "--identifier",
                identifier,
                "--file",
                str(output),
            ],
            capture_output=True,
            timeout=60,
            check=True,
        )
        assert output.read_bytes() == data
        assert receipt.stat().st_mode & 0o777 == 0o600
        # Credentials never appear in the resumable upload manifest.
        assert (
            content.directory / "owner.token"
        ).read_text().strip() not in receipt.read_text()
    finally:
        server.terminate()
        server.wait(timeout=10)
