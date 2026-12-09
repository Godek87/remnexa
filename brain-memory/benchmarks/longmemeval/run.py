"""LongMemEval retrieval benchmark for the Remnexa journal (extract -> /search).

Each question gets a fresh tenant: every haystack turn is ingested as one source
(split at 3,500 bytes), extracted by the configured local model, then the question
is searched. Retrieved facts map back to turns/sessions via their source id.

    uv run python benchmarks/longmemeval/run.py data/longmemeval_oracle.json \
        --limit 12 --out results/oracle.jsonl
    uv run python benchmarks/longmemeval/report.py results/oracle.jsonl
"""

from __future__ import annotations

import argparse
import json
import tempfile
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import psycopg
from brain_data.infrastructure.secret_store import FileSecretStore
from brain_fabric.domain.scope import TenantScope
from brain_fabric.infrastructure.event_transport_schema import install_event_transport

from brain_memory.application.journal_reader import JournalReader
from brain_memory.domain.learning import JournalQuery
from brain_memory.domain.models import MemoryNamespace
from brain_memory.domain.source_ledger import SourceInput
from brain_memory.infrastructure.local_model import LocalModelConfig
from brain_memory.interfaces.cli import issue_key, private_file
from brain_memory.interfaces.config import KeyGrant, ServerConfig
from brain_memory.interfaces.runtime import CustomerRuntime

KS = (1, 3, 5, 10)
CHUNK_BYTES = 3500


def parse_date(text: str) -> datetime:
    return datetime.strptime(text, "%Y/%m/%d (%a) %H:%M").replace(tzinfo=UTC)


def chunks(text: str) -> list[str]:
    out, cur = [], ""
    for word in text.split(" "):
        piece = (cur + " " + word) if cur else word
        if len(piece.encode()) > CHUNK_BYTES and cur:
            out.append(cur)
            cur = word
        else:
            cur = piece
    return [*out, cur] if cur else out


def sources(item: dict) -> list[tuple[str, str, datetime, int, int, bool]]:
    """(source_id, text, event_time, session_idx, turn_idx, has_answer)."""
    rows = []
    for si, (session, date) in enumerate(
        zip(item["haystack_sessions"], item["haystack_dates"], strict=True)
    ):
        start = parse_date(date)
        for ti, turn in enumerate(session):
            for ci, text in enumerate(chunks(f"{turn['role']}: {turn['content']}")):
                rows.append(
                    (
                        f"s{si:03d}t{ti:03d}c{ci}",
                        text,
                        start + timedelta(seconds=ti),
                        si,
                        ti,
                        bool(turn.get("has_answer")),
                    )
                )
    return rows


class Tenant:
    def __init__(self, root: Path, model: str, dsn: str, admin: str) -> None:
        self.admin = admin
        self.dir = root / uuid4().hex
        (self.dir / "secrets").mkdir(parents=True)
        self.scope = TenantScope(tenant_id="lme-" + uuid4().hex)
        ns = MemoryNamespace(scope=self.scope, owner="bench", workspace="lme")
        config = ServerConfig(
            namespaces={"lme": ns},
            keys={
                "bench": KeyGrant(
                    credential_ref="bench-hash",
                    grants={"lme": ("read", "write", "forget")},
                )
            },
            requests_per_minute=10000,
            local_model=LocalModelConfig(model=model),
        )
        private_file(self.dir / "config.json", config.model_dump_json())
        private_file(self.dir / "secrets/database", dsn)
        issue_key(self.dir, "bench", self.dir / "bench.token")
        with psycopg.connect(admin) as conn:
            conn.execute("SELECT pg_advisory_xact_lock(75681394020)")
            install_event_transport(
                conn, schema=config.transport_schema, app_role="brain_app"
            )
        self.runtime = CustomerRuntime(config, FileSecretStore(self.dir / "secrets"))
        self.runtime.initialize()
        self.access = self.runtime.access("bench", "lme")

    def cleanup(self) -> None:
        with psycopg.connect(self.admin) as conn:
            for table in (
                "brain_memory_projection_v1",
                "remnexa_sources_v1",
                "brain_memory_state_v1",
            ):
                conn.execute(
                    f"DELETE FROM {table} WHERE tenant_id=%s", (self.scope.tenant_id,)
                )


def run_one(item: dict, args: argparse.Namespace, root: Path) -> dict:
    tenant = Tenant(root, args.model, args.dsn, args.admin)
    rows = sources(item)
    meta = {sid: (si, ti, ans) for sid, _, _, si, ti, ans in rows}
    t0 = time.monotonic()
    journal = tenant.runtime.journal(tenant.access)
    ctx, ns = tenant.access.context, tenant.access.namespace
    for sid, text, when, *_ in rows:
        journal.ingest(
            ctx, ns, sid, SourceInput(revision=1, text=text, event_time=when)
        )
    states: dict[str, int] = {}
    while (job := journal.process_once(ctx, ns)) is not None:
        states[job.state] = states.get(job.state, 0) + 1
    t1 = time.monotonic()
    now = datetime.now(UTC)
    readout = JournalReader(
        tenant.runtime.projections(tenant.access), tenant.runtime.model
    ).search(
        JournalQuery(
            text=item["question"][:2000],
            valid_at=now,
            known_at=now,
            max_items=50,
            max_chars=100000,
            semantic=args.semantic,
        )
    )
    t2 = time.monotonic()
    turns: list[str] = []
    sessions: list[int] = []
    context = []
    for fact in readout.facts:
        sid = fact.source.ref
        si, ti, _ = meta[sid]
        key = f"{si}:{ti}"
        if key not in turns:
            turns.append(key)
        if si not in sessions:
            sessions.append(si)
        context.append(
            {
                "date": fact.event_at.isoformat(),
                "quote": fact.claim.quote,
                "source": sid,
            }
        )
    gold_s = {
        item["haystack_session_ids"].index(x)
        for x in item["answer_session_ids"]
        if x in item["haystack_session_ids"]
    }
    gold_t = {f"{si}:{ti}" for si, ti, ans in meta.values() if ans}
    metrics = {}
    for k in KS:
        top_s, top_t = set(sessions[:k]), set(turns[:k])
        metrics[f"session_any@{k}"] = float(bool(gold_s & top_s))
        metrics[f"session_all@{k}"] = float(bool(gold_s) and gold_s <= top_s)
        metrics[f"turn_any@{k}"] = float(bool(gold_t & top_t))
    if not args.keep:
        tenant.cleanup()
    return {
        "question_id": item["question_id"],
        "question_type": item["question_type"],
        "abstention": item["question_id"].endswith("_abs"),
        "sources": len(rows),
        "jobs": states,
        "facts": len(readout.facts),
        "insufficient_evidence": readout.insufficient_evidence,
        "degraded": readout.degraded,
        "retrieved_sessions": sessions,
        "metrics": metrics if gold_s else {},
        "context": context,
        "seconds": {"extract": round(t1 - t0, 1), "search": round(t2 - t1, 2)},
    }


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("data", type=Path)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--limit", type=int, default=0, help="questions per type (0 = all)")
    p.add_argument("--types", default="", help="comma-separated question types")
    p.add_argument("--model", default="qwen3.5:4b-q4_K_M")
    p.add_argument(
        "--semantic", action="store_true", help="local-model query expansion"
    )
    p.add_argument("--keep", action="store_true", help="keep tenant rows")
    p.add_argument("--dsn", default="postgresql://brain_app@localhost:5432/fabric")
    p.add_argument("--admin", default="postgresql://localhost:5432/fabric")
    args = p.parse_args()

    items = json.loads(args.data.read_text())
    wanted = set(filter(None, args.types.split(",")))
    done = set()
    if args.out.exists():
        done = {json.loads(line)["question_id"] for line in args.out.open()}
    per_type: dict[str, int] = {}
    selected = []
    for item in items:
        t = item["question_type"]
        if wanted and t not in wanted:
            continue
        if args.limit and per_type.get(t, 0) >= args.limit:
            continue
        per_type[t] = per_type.get(t, 0) + 1
        if item["question_id"] not in done:
            selected.append(item)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp, args.out.open("a") as out:
        for n, item in enumerate(selected, 1):
            row = run_one(item, args, Path(tmp))
            out.write(json.dumps(row, ensure_ascii=False) + "\n")
            out.flush()
            m = row["metrics"].get("session_any@5", "-")
            print(
                f"[{n}/{len(selected)}] {row['question_id']} {row['question_type']} "
                f"sources={row['sources']} facts={row['facts']} s_any@5={m} {row['seconds']}",
                flush=True,
            )


if __name__ == "__main__":
    main()
