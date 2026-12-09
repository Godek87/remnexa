from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING

from brain_memory.application.desktop import DesktopCapture
from brain_memory.domain.activity import ActivityBinding, ProducerPolicy
from brain_memory.domain.desktop import DesktopConfig, ForegroundSample
from brain_memory.infrastructure.desktop_outbox import SQLiteDesktopOutbox
from brain_memory.interfaces.config import ServerConfig
from tests.activity_support import ActivityCustomer

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from brain_memory.application.desktop_ports import DesktopOutbox, ForegroundSource

CONFIG = DesktopConfig(
    identifier="desktop-test", enabled=True, allowed_apps=("com.example.Work",)
)
POLICY = ProducerPolicy(
    identifier=CONFIG.identifier,
    version=CONFIG.version,
    origin="desktop",
    event_types=("desktop.application_observed",),
)


class Source:
    calls = 0

    def __init__(
        self,
        bundle: str | None = "com.example.Work",
        after: Callable[[], None] | None = None,
    ) -> None:
        self.bundle, self.after = bundle, after

    def sample(self) -> ForegroundSample:
        self.calls += 1
        if self.after is not None:
            self.after()
        return ForegroundSample(bundle_id=self.bundle)


class DesktopCustomer(ActivityCustomer):
    def __init__(self, directory: Path) -> None:
        super().__init__(directory)
        data = self.config.model_dump()
        data["keys"]["producer"]["activity"]["work"] = ActivityBinding(
            producer=POLICY
        ).model_dump()
        self.config = ServerConfig.model_validate(data)
        (directory / "config.json").write_text(self.config.model_dump_json())
        self.runtime = self.restart()

    def capture(
        self,
        directory: Path,
        source: ForegroundSource | None = None,
        config: DesktopConfig = CONFIG,
    ) -> DesktopCapture:
        token = (self.directory / "producer.token").read_text().strip()
        access = self.runtime.access(
            "producer",
            "work",
            credential_hash=hashlib.sha256(token.encode()).hexdigest(),
        )
        outbox: DesktopOutbox = SQLiteDesktopOutbox(directory, "a" * 64)
        probe: ForegroundSource = source if source is not None else Source()
        return DesktopCapture(
            config, probe, outbox, self.runtime.activity(access), self.runtime.clock
        )
