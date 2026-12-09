from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from brain_fabric.domain.fault import FaultError
from fastapi.testclient import TestClient
from psycopg import sql

from brain_memory.domain.transcripts import SpeechRequest, TranscriptEdit
from brain_memory.infrastructure.transcript_schema import TABLES, ready
from brain_memory.interfaces.http import create_app
from tests.content_support import ContentCustomer
from tests.speech_support import ExactSpeech, queued, result, upload_audio

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from pytest import MonkeyPatch

    from brain_memory.application.transcript_ports import TranscriptStore
    from brain_memory.domain.speech import SpeechInput, SpeechResult

pytestmark = pytest.mark.integration


@pytest.fixture
def speech_customer(tmp_path: Path) -> Iterator[ContentCustomer]:
    c = ContentCustomer(tmp_path / "customer")
    try:
        yield c
    finally:
        c.client.close()
        c.cleanup()


def test_v03_unavailable_retry_and_restart(speech_customer: ContentCustomer) -> None:
    c = speech_customer
    upload_audio(c)
    body = {"asset_id": "voice", "language": "en"}
    path = "/speech/requests/recording"
    assert c.call("PUT", path, body).json()["status"] == "queued"
    denied = c.call("PUT", "/speech/requests/other", body, key="foreign")
    assert denied.status_code == 403
    absent = c.call("POST", "/speech/process-one")
    assert absent.json()["status"] == "unavailable"
    assert c.memory.status("voice").state == "ready"
    c.runtime.speech_provider = ExactSpeech()
    assert c.call("POST", path + "/retry").json()["status"] == "queued"
    done = c.call("POST", "/speech/process-one")
    assert done.json()["status"] == "completed"
    assert done.json()["attempts"] == 2
    assert c.call("PUT", path, body).json() == done.json()
    assert c.call("PUT", path, {**body, "language": "ru"}).status_code == 409
    restarted = c.restart()
    voice = restarted.speech(restarted.access("owner", "work"))
    port: TranscriptStore = voice.store
    assert port is voice.store
    assert voice.read("voice", 1).result.segments[0].text.endswith("Friday.")
    assert voice.search("Friday", "")[0].audio == c.memory.status("voice").evidence
    assert c.memory.publish(c.runtime.events) >= 2
    assert c.call("POST", path + "/retry").status_code == 409


def test_v03_fencing_and_atomic_commit(
    speech_customer: ContentCustomer, monkeypatch: MonkeyPatch
) -> None:
    c = speech_customer
    request = queued(c)
    voice = c.runtime.speech(c.access)
    lease = voice.store.claim()
    assert lease is not None
    with c.runtime.scoped.connection(c.scope) as conn:
        conn.execute(
            "UPDATE remnexa_speech_jobs_v1 SET "
            "lease_until=clock_timestamp()-interval '1 second' "
            "WHERE tenant_id=%s AND namespace_key=%s",
            (c.scope.tenant_id, c.access.namespace.key),
        )
    resumed = c.restart().speech(c.access)
    fresh = resumed.store.claim()
    assert fresh is not None and fresh.token != lease.token
    with pytest.raises(FaultError, match="expired"):
        voice.store.finish(c.access.context, lease, result(request))

    def crash(*args: object, **kwargs: object) -> None:
        raise RuntimeError("injected before durable publication intent")

    with monkeypatch.context() as patch:
        patch.setattr(type(resumed.store), "_intent", crash)
        with pytest.raises(RuntimeError, match="injected"):
            resumed.store.finish(c.access.context, fresh, result(request))
    with pytest.raises(FaultError):
        resumed.read("voice", 1)
    saved = resumed.store.finish(c.access.context, fresh, result(request))
    assert resumed.store.finish(c.access.context, fresh, result(request)) == saved
    with pytest.raises(FaultError):
        resumed.store.finish(c.access.context, fresh, result(request, "Changed input"))
    assert resumed.job("request").status == "completed"


def test_v04_permissions_erasure_and_rls(speech_customer: ContentCustomer) -> None:
    c = speech_customer
    queued(c)
    voice = c.runtime.speech(c.access)
    voice.process_one()
    old = voice.read("voice", 1)
    assert (
        c.call(
            "GET", "/speech/transcripts/voice/revisions/1", key="limited"
        ).status_code
        == 403
    )
    assert c.call("GET", "/speech/search?query=Friday", key="limited").json() == []
    assert (
        c.call("GET", "/speech/transcripts/voice/revisions/1", key="reader").status_code
        == 403
    )
    for key, ns in [("owner", "private"), ("other", "other")]:
        scoped = c.runtime.speech(c.runtime.access(key, ns))
        assert scoped.search("Friday", "") == ()
        with pytest.raises(FaultError):
            scoped.read("voice", 1)
    ready(c.runtime.scoped, c.access.namespace)
    with c.runtime.scoped.connection(c.scope) as conn:
        for table in TABLES:
            rows = conn.execute(
                sql.SQL("SELECT DISTINCT tenant_id FROM {}").format(
                    sql.Identifier(table)
                )
            ).fetchall()
            assert all(row[0] == c.scope.tenant_id for row in rows)
    c.memory.erase("asset", "voice")
    assert voice.verify(old.evidence) == "denied"
    assert voice.search("Friday", "") == ()
    with pytest.raises(FaultError):
        voice.read("voice", 1)
    with pytest.raises(FaultError):
        voice.request("again", SpeechRequest(asset_id="voice", language="en"))
    with c.runtime.scoped.connection(c.scope) as conn:
        for table in TABLES[1:]:
            assert conn.execute(
                sql.SQL(
                    "SELECT count(*) FROM {} WHERE tenant_id=%s AND namespace_key=%s"
                ).format(sql.Identifier(table)),
                (c.scope.tenant_id, c.access.namespace.key),
            ).fetchone() == (0,)
        assert conn.execute(
            "SELECT reserved FROM remnexa_content_budget_v1 "
            "WHERE tenant_id=%s AND namespace_key=%s",
            (c.scope.tenant_id, c.access.namespace.key),
        ).fetchone() == (0,)


@pytest.mark.parametrize("action", ["erase", "revoke"])
def test_v04_source_changes_during_inference(
    speech_customer: ContentCustomer, action: str
) -> None:
    c = speech_customer
    queued(c)

    class Interrupted(ExactSpeech):
        def transcribe(self, original: Path, request: SpeechInput) -> SpeechResult:
            answer = super().transcribe(original, request)
            if action == "erase":
                c.memory.erase("asset", "voice")
            else:
                (c.directory / "secrets/owner-hash").write_text("revoked")
            return answer

    c.runtime.speech_provider = Interrupted()
    with pytest.raises(FaultError):
        c.runtime.speech(c.access).process_one()
    with c.runtime.scoped.connection(c.scope) as conn:
        assert conn.execute(
            "SELECT count(*) FROM remnexa_transcripts_v1 "
            "WHERE tenant_id=%s AND namespace_key=%s",
            (c.scope.tenant_id, c.access.namespace.key),
        ).fetchone() == (0,)


def test_v05_corrections_exact_retries_and_freshness(
    speech_customer: ContentCustomer,
) -> None:
    c = speech_customer
    queued(c)
    voice = c.runtime.speech(c.access)
    voice.process_one()
    first = voice.read("voice", 1)
    edit = TranscriptEdit(
        expected_revision=1,
        request_id="review",
        segments=(
            first.result.segments[0].model_copy(
                update={"text": "The delivery is on Monday."}
            ),
        ),
    )
    second = voice.correct("voice", edit)
    assert second.revision == 2 and second.origin == "source_correction"
    assert voice.correct("voice", edit) == second
    assert (
        voice.verify(first.evidence) == "stale"
        and voice.verify(second.evidence) == "current"
    )
    assert voice.read("voice", 1) == first
    assert not voice.search("Friday", "")
    hit = voice.search("Monday", "")[0]
    assert hit.transcript == second.evidence and hit.segment.start_ms == 100
    assert hit.audio == first.result.source
    with pytest.raises(FaultError):
        voice.correct("voice", edit.model_copy(update={"request_id": "new"}))
    with pytest.raises(FaultError):
        voice.correct("voice", edit.model_copy(update={"expected_revision": 2}))
    assert c.memory.chunk("voice", 0)
    with TestClient(create_app(c.restart())) as client:
        assert client.post(
            "/v1/namespaces/work/speech/evidence/verify",
            json=first.evidence.model_dump(),
            headers=c.headers(),
        ).json() == {"freshness": "stale"}
