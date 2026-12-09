"""Qualify the optional extension gateway against real scoped storage."""

from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from brain_memory.domain.activity import ActivityData, ActivityInput, ObjectRef
from brain_memory.interfaces.capture_host_http import create_capture_host
from tests.integration.test_capture_host import host as host

if TYPE_CHECKING:
    from brain_memory.interfaces.capture_host_runtime import CaptureHostRuntime

pytestmark = pytest.mark.integration


def test_s06_extension_gateway_identity_retry_and_revocation(
    host: CaptureHostRuntime,
) -> None:
    """Preserve one scoped original and reject forged or revoked authority."""
    with TestClient(create_capture_host(host), base_url=host.config.origin) as client:
        client.headers["origin"] = host.config.origin
        session = client.post("/api/session", json={"member": "alice"}).json()
        client.headers["x-csrf-token"] = session["csrf"]
        item = ActivityInput(
            event_id=str(uuid4()),
            event_type="ui.element_activated",
            occurred_at=datetime.now(UTC),
            stream_id=str(uuid4()),
            session_id=session["epoch"],
            sequence=1,
            objects=(ObjectRef(kind="task", identifier="release-notes"),),
            data=ActivityData(label="task.open"),
        )
        body = {
            "epoch": session["epoch"],
            "batch": {"events": [item.model_dump(mode="json")]},
        }
        response = client.post("/api/extension/capture", json=body)
        assert (
            response.status_code == 200 and response.json()[0]["status"] == "accepted"
        )
        identifier = response.json()[0]["identifier"]
        original = host.memory("alice").read(identifier)
        assert original is not None and original.person_id == "alice"
        assert (
            original.producer == "host-extension"
            and original.authority == "browser_observation"
        )
        assert host.memory("bob").read(identifier) is None
        duplicate = client.post("/api/extension/capture", json=body)
        assert duplicate.json()[0]["status"] == "duplicate"
        assert duplicate.json()[0]["identifier"] == identifier
        assert (
            client.post(
                "/api/extension/capture",
                json=body,
                headers={"origin": "chrome-extension://untrusted"},
            ).status_code
            == 403
        )
        assert (
            client.post(
                "/api/extension/capture", json=body, headers={"x-csrf-token": "wrong"}
            ).status_code
            == 403
        )
        item_body = item.model_dump(mode="json")
        for extra in (
            {"account_id": "bob"},
            {"data": {"label": "task.open", "detail": "private secret"}},
            {"event_type": "business.record_updated"},
        ):
            forged = {
                "epoch": session["epoch"],
                "batch": {"events": [{**item_body, **extra}]},
            }
            assert client.post("/api/extension/capture", json=forged).status_code == 403
        assert client.delete("/api/session").status_code == 200
        assert client.post("/api/extension/capture", json=body).status_code == 401
        bob = client.post("/api/session", json={"member": "bob"}).json()
        client.headers["x-csrf-token"] = bob["csrf"]
        assert client.post("/api/extension/capture", json=body).status_code == 403


def test_s06_unconfigured_extension_does_not_inherit_browser_permission(
    host: CaptureHostRuntime,
) -> None:
    """Older configurations retain SDK capture without granting MV3 access."""
    host.service.config = host.config.model_copy(update={"extension_key": None})
    with TestClient(create_capture_host(host), base_url=host.config.origin) as client:
        client.headers["origin"] = host.config.origin
        session = client.post("/api/session", json={"member": "alice"}).json()
        client.headers["x-csrf-token"] = session["csrf"]
        event = ActivityInput(
            event_id=str(uuid4()),
            event_type="ui.page_viewed",
            occurred_at=datetime.now(UTC),
            stream_id=str(uuid4()),
            session_id=session["epoch"],
            sequence=1,
            objects=(ObjectRef(kind="task", identifier="release-notes"),),
            data=ActivityData(label="page.view", route="/"),
        )
        body = {
            "epoch": session["epoch"],
            "batch": {"events": [event.model_dump(mode="json")]},
        }
        assert client.post("/api/extension/capture", json=body).status_code == 403
        assert client.post("/api/capture", json=body).json()[0]["status"] == "accepted"
