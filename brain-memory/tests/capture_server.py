"""Изолированный synthetic host для браузерной приёмки, не production runtime."""

from __future__ import annotations

import os
from pathlib import Path
from tempfile import TemporaryDirectory

import psycopg
import uvicorn
from psycopg import sql

from brain_memory.infrastructure.activity_schema import TABLES
from brain_memory.infrastructure.capture_host_store import _TABLES as HOST_TABLES
from brain_memory.infrastructure.content_schema import TABLES as CONTENT_TABLES
from brain_memory.infrastructure.transcript_schema import TABLES as SPEECH_TABLES
from brain_memory.interfaces.capture_cli import initialize_host
from brain_memory.interfaces.capture_host_http import create_capture_host


def main() -> None:
    """Создаёт отдельный tenant, удаляет только его mutable тестовые строки."""
    with TemporaryDirectory(prefix="remnexa-browser-test-") as root:
        directory = Path(root)
        database = directory / "database"
        database.write_text("postgresql://brain_app@localhost:5432/fabric")
        database.chmod(0o600)
        runtime = initialize_host(directory / "host", database, 8823)
        speech_path = os.environ.get("REMNEXA_TEST_SPEECH_CONFIG")
        if speech_path:
            from brain_memory.infrastructure.local_speech import WhisperCpp
            from brain_memory.infrastructure.speech_process import LocalSpeechConfig

            config = LocalSpeechConfig.model_validate_json(
                Path(speech_path).read_bytes()
            )
            runtime.memory_runtime.speech_provider = WhisperCpp(config)
        frontend = Path(__file__).resolve().parents[1] / "web/dist"
        try:
            uvicorn.run(
                create_capture_host(runtime, frontend),
                host="127.0.0.1",
                port=8823,
                access_log=False,
                proxy_headers=False,
            )
        finally:
            with psycopg.connect("postgresql://localhost:5432/fabric") as admin:
                for name in (
                    *CONTENT_TABLES,
                    *SPEECH_TABLES,
                    *HOST_TABLES,
                    *TABLES,
                    "brain_memory_projection_v1",
                    "remnexa_sources_v1",
                    "brain_memory_state_v1",
                ):
                    admin.execute(
                        sql.SQL("DELETE FROM {} WHERE tenant_id=%s").format(
                            sql.Identifier(name)
                        ),
                        (runtime.store.ns.scope.tenant_id,),
                    )


if __name__ == "__main__":
    main()
