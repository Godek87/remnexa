"""Сквозной пример локальной памяти с настоящим API и проверяемым исходом."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import httpx


def run(url: str, key_file: Path, output: Path) -> None:
    """Сохраняет только synthetic результаты; ключ не попадает в отчёт."""
    prefix = "/v1/namespaces/default"
    with httpx.Client(
        base_url=url,
        timeout=120,
        trust_env=False,
        headers={"Authorization": "Bearer " + key_file.read_text().strip()},
    ) as client:

        def call(method: str, route: str, payload: object = None) -> object:
            response = client.request(method, prefix + route, json=payload)
            response.raise_for_status()
            return response.json()

        original = {
            "revision": 1,
            "text": "Mira owns Project Orion. The recovery code is cobalt-731.",
            "event_time": "2021-01-01T00:00:00Z",
        }
        pending = call("PUT", "/journal/demo-orion", original)
        completed = call("POST", "/process")
        now = datetime.now(UTC).isoformat()
        recalled = call(
            "POST",
            "/search",
            {
                "text": "Orion recovery code",
                "valid_at": now,
                "known_at": now,
                "semantic": True,
                "max_items": 4,
            },
        )
        passed = Decimal("0.1") + Decimal("0.2") == Decimal("0.3")
        source = call(
            "PUT",
            "/sources/demo-outcome",
            {
                "revision": 1,
                "text": (
                    "Currency test: Decimal('0.1') + Decimal('0.2') "
                    "equals Decimal('0.3'). Result: passed."
                ),
                "event_time": "2026-10-21T00:00:00Z",
            },
        )
        if not isinstance(source, dict):
            raise ValueError("invalid API source")
        evidence = {
            "source": "remnexa-upload",
            "ref": "demo-outcome",
            "revision": "1",
            "sha256": source["sha256"],
        }
        method = {
            "identifier": "demo-decimal-v1",
            "source": evidence,
            "task": "Add currency amounts",
            "plan": "Construct Decimal values from strings and verify the exact sum.",
            "conditions": ["Python", "currency"],
        }
        call("POST", "/methods", method)
        call(
            "POST",
            "/outcomes",
            {
                "identifier": "demo-decimal-check",
                "source": evidence,
                "method_id": "demo-decimal-v1",
                "task": "Compute invoice total",
                "actions": ["Executed Decimal addition and compared exact result"],
                "conditions": ["Python", "currency"],
                "result": "passed" if passed else "failed",
                "quote": "Result: passed.",
            },
        )
        reused = call(
            "POST", "/methods/select", {"conditions": ["Python", "currency", "EUR"]}
        )
        result = {
            "scenario": "real local HTTP and Ollama; synthetic business inputs",
            "pending": pending,
            "processing": completed,
            "search": recalled,
            "actual_decimal_check": passed,
            "reused": reused,
        }
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")


def main() -> None:
    """Читает ключ из private file; результат пишет в выбранный файл."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://127.0.0.1:8811")
    parser.add_argument("--key-file", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    run(args.url, args.key_file, args.output)


if __name__ == "__main__":
    main()
