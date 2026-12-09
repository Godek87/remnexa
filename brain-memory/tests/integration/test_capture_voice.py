from __future__ import annotations

import base64
from typing import TYPE_CHECKING

import pytest
from fastapi.testclient import TestClient

from brain_memory.domain.content import digest
from brain_memory.interfaces.capture_host_http import create_capture_host
from tests.integration.test_capture_host import host as host
from tests.speech_support import ExactSpeech, pcm

if TYPE_CHECKING:
    from brain_memory.interfaces.capture_host_runtime import CaptureHostRuntime

pytestmark = pytest.mark.integration


def login(client: TestClient, member: str = "alice") -> dict[str, str]:
    response = client.post("/api/session", json={"member": member})
    assert response.status_code == 200
    body: dict[str, str] = response.json()
    client.headers["x-csrf-token"] = body["csrf"]
    client.headers["x-host-epoch"] = body["epoch"]
    return body


def manifest(data: bytes) -> dict[str, object]:
    return {
        "media_type": "audio/wav",
        "language": "en",
        "size": len(data),
        "sha256": digest(data),
        "captured_at": "2026-10-23T00:00:00Z",
    }


def test_v04_host_voice_current_session_and_original_ranges(
    host: CaptureHostRuntime,
) -> None:
    host.memory_runtime.speech_provider = ExactSpeech()
    with TestClient(create_capture_host(host), base_url=host.config.origin) as client:
        client.headers["origin"] = host.config.origin
        alice = login(client)
        raw = pcm()
        assert client.put("/api/voice/test", json=manifest(raw)).status_code == 200
        chunk = {"data_base64": base64.b64encode(raw).decode(), "sha256": digest(raw)}
        assert client.put("/api/voice/test/chunks/0", json=chunk).status_code == 200
        assert client.post("/api/voice/test/finalize").json()["state"] == "ready"
        assert client.put("/api/voice/test/request").json()["status"] == "queued"
        assert client.post("/api/voice/test/process").json()["status"] == "completed"
        assert (
            client.get("/api/voice/test/transcripts/1").json()["transcript"]["revision"]
            == 1
        )
        url = "/api/voice/test/audio?epoch=" + alice["epoch"]
        response = client.get(url, headers={"range": "bytes=12-111"})
        assert response.status_code == 206 and response.content == raw[12:112]
        assert response.headers["content-range"] == f"bytes 12-111/{len(raw)}"
        assert client.get(url, headers={"range": "bytes=-12"}).content == raw[-12:]
        assert client.get(url).content == raw
        for value in ("bytes=-0", "bytes=999999999-", "bytes=0-4,8-9", "bytes=-"):
            assert client.get(url, headers={"range": value}).status_code == 416
        bob = login(client, "bob")
        assert client.get(url).status_code == 403
        assert (
            client.get("/api/voice/test/audio?epoch=" + bob["epoch"]).status_code == 403
        )
        assert client.get("/api/voice/test/transcripts/1").status_code == 403
        assert client.get("/api/voice-search?query=delivery").json() == []
        assert (
            client.put(
                "/api/voice/test",
                json=manifest(raw),
                headers={"x-host-epoch": alice["epoch"]},
            ).status_code
            == 403
        )
        assert (
            client.put(
                "/api/voice/test",
                json={
                    **manifest(raw),
                    "objects": [{"kind": "conversation", "identifier": "notes-alice"}],
                },
            ).status_code
            == 422
        )


def test_v07_host_partial_corrupt_and_unavailable_original(
    host: CaptureHostRuntime,
) -> None:
    with TestClient(create_capture_host(host), base_url=host.config.origin) as client:
        client.headers["origin"] = host.config.origin
        current = login(client)
        raw = pcm()
        assert client.put("/api/voice/partial", json=manifest(raw)).status_code == 200
        assert client.post("/api/voice/partial/finalize").status_code == 409
        assert client.put("/api/voice/partial/request").status_code == 409
        assert (
            client.get("/api/voice/partial/audio?epoch=" + current["epoch"]).status_code
            == 409
        )
        bad = {"data_base64": base64.b64encode(raw).decode(), "sha256": "f" * 64}
        assert client.put("/api/voice/partial/chunks/0", json=bad).status_code == 422
        assert client.get("/api/voice/partial").json()["received"] == []
        bad["sha256"] = digest(raw)
        assert client.put("/api/voice/partial/chunks/0", json=bad).status_code == 200
        assert client.post("/api/voice/partial/finalize").status_code == 200
        assert client.put("/api/voice/partial/request").status_code == 200
        assert (
            client.post("/api/voice/partial/process").json()["status"] == "unavailable"
        )
        assert client.get("/api/voice/partial").json()["state"] == "ready"
        assert (
            client.get("/api/voice/partial/audio?epoch=" + current["epoch"]).content
            == raw
        )
