"""Operator command for the durable work ledger and the claim-extraction worker."""

from __future__ import annotations

import argparse
import hashlib
import json
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import uuid4

import psycopg
from brain_data.infrastructure.secret_store import FileSecretStore
from brain_fabric.domain.fault import FaultError

from brain_memory.application.claim_extraction import ClaimExtractor
from brain_memory.application.claim_search import search_claims
from brain_memory.application.consolidation import ConsolidationWork
from brain_memory.application.work import (
    ClaimEmbeddingWork,
    ClaimExtractionWork,
    WorkHandler,
    run_once,
)
from brain_memory.domain.claim_search import ClaimQuery
from brain_memory.domain.work import (
    CLAIM_EMBED,
    CLAIM_WORK,
    CONSOLIDATE_SUBJECT,
    CONSOLIDATE_WORK,
)
from brain_memory.infrastructure import claim_schema, consolidation_store, work_store
from brain_memory.infrastructure.asset_text import PostgresAssetText
from brain_memory.infrastructure.claim_reader import PostgresClaimReader
from brain_memory.infrastructure.claim_store import PostgresClaimStore
from brain_memory.infrastructure.local_model import OllamaMemory
from brain_memory.infrastructure.optional_schema import SchemaUnavailableError
from brain_memory.interfaces.config import load_config
from brain_memory.interfaces.runtime import CustomerRuntime

if TYPE_CHECKING:
    from brain_memory.domain.models import MemoryNamespace

IDLE_SECONDS = 5.0


def main() -> None:
    """Install, status, dead-letter replay, a bounded worker loop and claim search."""
    parser = argparse.ArgumentParser(prog="remnexa-work")
    parser.add_argument(
        "command",
        choices=(
            "init",
            "status",
            "replay",
            "run",
            "search",
            "consolidate",
            "longterm",
            "decisions",
        ),
    )
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--key-file", type=Path, required=True)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--subject", help="asset id for replay")
    parser.add_argument("--query", help="text for search")
    parser.add_argument("--forever", action="store_true", help="keep polling")
    parser.add_argument("--after", type=int, default=0, help="decisions: after seq")
    parser.add_argument(
        "--consolidation-model",
        action="store_true",
        help="let the configured local model propose promotions (off by default)",
    )
    args = parser.parse_args()
    try:
        _run(args)
    except SchemaUnavailableError:
        parser.exit(1, "Work storage not installed. Run the init command first.\n")
    except OSError, ValueError, KeyError, FaultError, psycopg.Error:
        parser.exit(1, "Work unavailable or unauthorized. Check configuration.\n")


def _run(args: argparse.Namespace) -> None:
    runtime = CustomerRuntime(
        load_config(args.directory / "config.json"),
        FileSecretStore(args.directory / "secrets"),
    )
    bearer = args.key_file.read_text().strip()
    access = runtime.access(
        runtime.credentials.authenticate(bearer),
        args.namespace,
        credential_hash=hashlib.sha256(bearer.encode()).hexdigest(),
    )
    runtime.content(access).authorize("content_process")
    scoped, space = runtime.scoped, access.namespace
    if args.command == "init":
        work_store.install(scoped, space)
        claim_schema.install(scoped, space)
        consolidation_store.install(scoped, space)
    if args.command in {"longterm", "decisions", "consolidate"}:
        _consolidation_command(args, runtime, space)
        return
    if args.command == "search":
        if not args.query:
            raise ValueError("search requires --query")
        vectors = runtime.claim_vectors(space)
        answer = search_claims(
            ClaimQuery(text=args.query),
            PostgresClaimReader(scoped, space),
            {"vector": vectors} if vectors else None,
        )
        print(answer.model_dump_json())
        return
    ledger = work_store.PostgresWorkLedger(scoped, space)
    if args.command == "replay":
        if not args.subject:
            raise ValueError("replay requires --subject")
        print(json.dumps({"replayed": ledger.replay(CLAIM_WORK, args.subject)}))
        return
    if args.command == "run":
        _work(
            runtime,
            space,
            ledger,
            forever=args.forever,
            model=args.consolidation_model,
        )
    print(
        json.dumps(
            {
                "counts": ledger.counts(),
                "dead": [item.model_dump(mode="json") for item in ledger.dead()],
            }
        )
    )


def _work(
    runtime: CustomerRuntime,
    space: MemoryNamespace,
    ledger: work_store.PostgresWorkLedger,
    *,
    forever: bool,
    model: bool = False,
) -> None:
    if runtime.config.local_model is None:
        raise ValueError("local model not configured")
    scoped, vectors = runtime.scoped, runtime.claim_vectors(space)
    handlers: dict[str, WorkHandler] = {
        CONSOLIDATE_WORK: _consolidation(runtime, space, model=model),
        CLAIM_WORK: ClaimExtractionWork(
            ClaimExtractor(OllamaMemory(runtime.config.local_model)),
            PostgresClaimStore(
                scoped, space, follow_up=(CLAIM_EMBED,) if vectors else ()
            ),
            PostgresAssetText(scoped, space),
        ),
    }
    if vectors is not None:
        handlers[CLAIM_EMBED] = ClaimEmbeddingWork(vectors)
    while True:
        item = run_once(ledger, handlers)
        if item is not None:
            print(json.dumps(item.model_dump(mode="json")), flush=True)
            continue
        if vectors is not None:
            vectors.sweep()
        if not forever:
            return
        time.sleep(IDLE_SECONDS)


def _consolidation_command(
    args: argparse.Namespace, runtime: CustomerRuntime, space: MemoryNamespace
) -> None:
    """Operator view and trigger; never exposed through MCP or HTTP writes."""
    store = consolidation_store.PostgresConsolidationStore(runtime.scoped, space)
    if args.command == "decisions":
        for entry in store.decisions(after=args.after):
            print(entry.model_dump_json())
        return
    if args.command == "longterm":
        now = datetime.now(UTC)
        print(store.readout(now, now).model_dump_json())
        return
    ledger = work_store.PostgresWorkLedger(runtime.scoped, space)
    ledger.enqueue(CONSOLIDATE_WORK, CONSOLIDATE_SUBJECT, uuid4().hex)
    handler = _consolidation(runtime, space, model=args.consolidation_model)
    while (item := run_once(ledger, {CONSOLIDATE_WORK: handler})) is not None:
        print(json.dumps(item.model_dump(mode="json")), flush=True)
    print(json.dumps({"consolidation": store.counts(), "work": ledger.counts()}))


def _consolidation(
    runtime: CustomerRuntime, space: MemoryNamespace, *, model: bool
) -> ConsolidationWork:
    """Deterministic by default; the model tier only with an explicit flag."""
    store = consolidation_store.PostgresConsolidationStore(runtime.scoped, space)
    if not model:
        return ConsolidationWork(store)
    if runtime.config.local_model is None:
        raise ValueError("local model not configured")
    return ConsolidationWork(store, OllamaMemory(runtime.config.local_model))


if __name__ == "__main__":
    main()
