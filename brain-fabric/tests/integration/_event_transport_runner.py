"""Процесс CH-047: handshake после commit/receive перед настоящим SIGKILL."""

import os
import signal
import sys
from typing import TYPE_CHECKING

from _event_transport_support import effect, event, transport

from brain_fabric import BrainEvent, TenantScope

if TYPE_CHECKING:
    import psycopg


def main() -> None:
    dsn = os.environ["CH047_APP_DSN"]
    schema = os.environ["CH047_SCHEMA"]
    engine = transport(dsn, schema)
    scope = TenantScope.for_tenant("tenant_a")
    mode, event_id = sys.argv[1:]
    if mode == "publish":
        item = event(event_id)
        engine.publish(scope, "orders", item)
        print(item.model_dump_json(), flush=True)
        signal.pause()
        return
    delivery = engine.receive(scope, "orders", "worker", timeout_seconds=5)
    if delivery is None:
        raise RuntimeError("delivery отсутствует")
    if mode == "receive":
        print(delivery.model_dump_json(), flush=True)
        signal.pause()
    elif mode == "effect_pause":

        def paused(conn: psycopg.Connection, item: BrainEvent) -> None:
            effect(conn, item)
            print("effect_uncommitted", flush=True)
            signal.pause()

        engine.process_one(scope, delivery, paused)
    else:
        engine.process_one(scope, delivery, effect)
        print(delivery.event.id, flush=True)


if __name__ == "__main__":
    main()
