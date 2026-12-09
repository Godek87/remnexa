#!/usr/bin/env python3
"""Five-minute Remnexa demo against a running stack (deploy/up.sh).

1. Upload two documents (journal API).
2. Wait until the local model has extracted their facts.
3. Search: exact quote, source revision and sha256, checked against the original.
4. Correct a fact (revision 2), then ask "as of a date" and "as known then".
5. Forget a document: it disappears from search and from the source API.
6. Ask the same question through remnexa-mcp (stdio MCP).
7. Activity trail: a week of actions around one contract (uploaded, emailed,
   edited, sent, call transcript, signed), recalled in time order.
8. Optionally (--claude) ask Claude Code itself through the MCP server.

Run from brain-memory/:
  uv run --project sdk/python --extra mcp python examples/demo/demo.py [--claude]
Every step asserts its result; any failure exits non-zero.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
NS = "/v1/namespaces/default"
CONTRACT_V1 = (
    "Northwind Logistics agreed to payment terms of net 30 days for all invoices."
)
CONTRACT_V2 = (
    "Northwind Logistics agreed to payment terms of net 45 days for all invoices."
)
NOTES = "Dana Kim said the pilot budget is 12000 EUR."


class Demo:
    def __init__(self, base: str, key: str) -> None:
        self.base, self.key = base, key
        self.started = time.monotonic()

    def say(self, text: str) -> None:
        print(f"[{time.monotonic() - self.started:6.1f}s] {text}", flush=True)

    def call(
        self, method: str, path: str, body: object = None, ok404: bool = False
    ) -> object:
        data = None if body is None else json.dumps(body).encode()
        request = urllib.request.Request(self.base + path, data=data, method=method)
        request.add_header("Authorization", "Bearer " + self.key)
        if data is not None:
            request.add_header("Content-Type", "application/json")
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                raw = response.read()
        except urllib.error.HTTPError as error:
            if ok404 and error.code == 404:
                return None
            fail(f"{method} {path}: {error.code} {error.read()[:300]!r}")
        return json.loads(raw) if raw else None

    def put(self, source: str, revision: int, text: str, event_time: str) -> None:
        job = self.call(
            "PUT",
            f"{NS}/journal/{source}",
            {"revision": revision, "text": text, "event_time": event_time},
        )
        assert isinstance(job, dict)
        self.say(
            f"  stored {source} r{revision} sha256={job['source']['sha256'][:16]}…"
        )

    def wait(self, sources: set[tuple[str, str]], timeout: float = 240) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            jobs = self.call("GET", f"{NS}/jobs")
            assert isinstance(jobs, list)
            state = {(j["source"]["ref"], j["source"]["revision"]): j for j in jobs}
            mine = [state.get(s) for s in sources]
            if all(j and j["state"] == "completed" for j in mine):
                for j in mine:
                    assert j is not None
                    usage = j["usage"] or {}
                    self.say(
                        f"  extracted {j['source']['ref']} r{j['source']['revision']}"
                        f" by {usage.get('model')}"
                        f" in {usage.get('elapsed_ms', 0) / 1000:.1f}s"
                    )
                return
            failed = [
                j
                for j in mine
                if j and j["state"] not in {"pending", "running", "completed"}
            ]
            if failed:
                fail(f"extraction failed: {failed[0]['state']} {failed[0]['error']}")
            time.sleep(1)
        fail("extraction timed out")

    def search(self, text: str, valid_at: str, known_at: str) -> list[dict]:
        found = self.call(
            "POST",
            f"{NS}/search",
            {"text": text, "valid_at": valid_at, "known_at": known_at},
        )
        assert isinstance(found, dict)
        return found["facts"]


def fail(message: str) -> None:
    print(f"FAIL {message}", file=sys.stderr, flush=True)
    raise SystemExit(1)


def now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def only(facts: list[dict], source: str) -> dict:
    mine = [f for f in facts if f["source"]["ref"] == source]
    if not mine:
        fail(f"no fact from {source}: {json.dumps(facts)[:300]}")
    return mine[0]


def show(demo: Demo, fact: dict) -> None:
    s = fact["source"]
    demo.say(f'  "{fact["claim"]["quote"]}"')
    demo.say(
        f"    source={s['ref']} revision={s['revision']} sha256={s['sha256'][:16]}… "
        f"({fact['epistemic']})"
    )


async def mcp_ask(base: str, key_file: Path, query: str) -> dict:
    from mcp import ClientSession
    from mcp.client.stdio import StdioServerParameters, stdio_client

    env = {
        **os.environ,
        "REMNEXA_BASE_URL": base,
        "REMNEXA_API_KEY_FILE": str(key_file),
        "REMNEXA_NAMESPACE": "default",
    }
    env.pop("REMNEXA_API_KEY", None)
    params = StdioServerParameters(
        command=sys.executable, args=["-m", "remnexa.mcp_server"], env=env
    )
    async with (
        stdio_client(params) as (read, write),
        ClientSession(read, write) as session,
    ):
        await session.initialize()
        tools = {t.name for t in (await session.list_tools()).tools}
        assert "memory_search" in tools, tools
        result = await session.call_tool("memory_search", {"query": query})
        if result.is_error:
            fail(f"MCP error: {result.content}")
        return json.loads(result.content[0].text)  # type: ignore[union-attr]


# A week of work around one contract: actions, messages and a call transcript.
# (days ago, time of day, what happened). Each event is one journal entry.
TRAIL = [
    (8, "09:12", "Olga Petrova uploaded the supply contract {c} with Acme Corp."),
    (8, "11:40", "Olga Petrova emailed the supply contract {c} to lawyer Mark Diaz."),
    (
        6,
        "16:05",
        "Mark Diaz returned the supply contract {c} with one change: "
        "delivery within 21 days instead of 14.",
    ),
    (5, "10:30", "Olga Petrova sent the revised supply contract {c} to Acme Corp."),
    (
        3,
        "14:20",
        "Call transcript: Acme Corp asked Olga Petrova to add a penalty clause "
        "to the supply contract {c}.",
    ),
    (2, "17:45", "Acme Corp signed the supply contract {c}."),
]


def activity(demo: Demo, run: str) -> str:
    contract = f"K-{run}"
    today = datetime.now(UTC).replace(microsecond=0)
    expected: dict[str, str] = {}
    for index, (days, clock, text) in enumerate(TRAIL):
        hour, minute = (int(x) for x in clock.split(":"))
        moment = today.replace(hour=hour, minute=minute, second=0)
        moment -= timedelta(days=days)
        source = f"activity-{run}-{index}"
        expected[source] = moment.strftime("%Y-%m-%dT%H:%M:%SZ")
        demo.put(source, 1, text.format(c=contract), expected[source])
    demo.wait({(source, "1") for source in expected})
    facts = demo.search(f"supply contract {contract}", now(), now())
    trail: dict[str, dict] = {}
    for fact in facts:
        ref = fact["source"]["ref"]
        if ref in expected and ref not in trail:
            trail[ref] = fact
    missing = sorted(set(expected) - set(trail))
    if missing:
        fail(f"events missing from the trail: {missing}")
    demo.say(f"  what happened with contract {contract}, in time order:")
    for ref in sorted(trail, key=lambda r: trail[r]["event_at"]):
        fact = trail[ref]
        if fact["event_at"] != expected[ref]:
            fail(f"{ref} event time {fact['event_at']} != {expected[ref]}")
        demo.say(
            f"  {fact['event_at'][:16].replace('T', ' ')}  {fact['claim']['quote']}"
        )
    demo.say(f"  verified: all {len(expected)} events found, each with its own time")
    return contract


def claude_ask(base: str, key_file: Path, question: str) -> str:
    claude = shutil.which("claude")
    if claude is None:
        fail("--claude needs the Claude Code CLI on PATH")
    config = {
        "mcpServers": {
            "remnexa": {
                "command": sys.executable,
                "args": ["-m", "remnexa.mcp_server"],
                "env": {
                    "REMNEXA_BASE_URL": base,
                    "REMNEXA_API_KEY_FILE": str(key_file),
                    "REMNEXA_NAMESPACE": "default",
                },
            }
        }
    }
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as handle:
        json.dump(config, handle)
    try:
        done = subprocess.run(
            [
                claude,
                "-p",
                question,
                "--mcp-config",
                handle.name,
                "--strict-mcp-config",
                "--allowedTools",
                "mcp__remnexa__memory_search",
            ],
            capture_output=True,
            text=True,
            timeout=240,
            check=False,
        )
    finally:
        os.unlink(handle.name)
    if done.returncode != 0:
        fail(f"claude exited {done.returncode}: {done.stderr[-400:]}")
    # Drop lines a personal ~/.claude/CLAUDE.md may append (e.g. usage tips).
    lines = [x for x in done.stdout.splitlines() if not x.startswith("\U0001f4a1")]
    return "\n".join(lines).strip()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="http://127.0.0.1:8811")
    parser.add_argument(
        "--key-file", type=Path, default=ROOT / "deploy/secrets/owner.token"
    )
    parser.add_argument(
        "--claude", action="store_true", help="also ask through Claude Code"
    )
    args = parser.parse_args()
    demo = Demo(args.base, args.key_file.read_text().strip())
    run = uuid.uuid4().hex[:6]
    contract, notes = f"contract-northwind-{run}", f"meeting-notes-{run}"

    demo.say("1. Upload two documents")
    demo.put(contract, 1, CONTRACT_V1, "2026-03-01T00:00:00Z")
    demo.put(notes, 1, NOTES, "2026-03-05T00:00:00Z")

    demo.say("2. Wait for the local model to extract facts")
    demo.wait({(contract, "1"), (notes, "1")})

    demo.say("3. Search: exact quote + source version")
    fact = only(demo.search("Northwind payment terms", now(), now()), contract)
    show(demo, fact)
    original = demo.call("GET", f"{NS}/sources/{contract}?revision=1")
    assert isinstance(original, dict)
    if fact["claim"]["quote"] not in original["payload"]["text"]:
        fail("quote is not an exact substring of the original")
    if original["sha256"] != fact["source"]["sha256"]:
        fail("cited sha256 differs from the stored original")
    demo.say("  verified: quote is verbatim in the original, sha256 matches")

    demo.say("4. Correct the fact (revision 2, effective 2026-06-01)")
    known_before = now()
    time.sleep(1)
    demo.put(contract, 2, CONTRACT_V2, "2026-06-01T00:00:00Z")
    demo.wait({(contract, "2")})
    current = only(demo.search("Northwind payment terms", now(), now()), contract)
    then = only(
        demo.search("Northwind payment terms", "2026-04-01T00:00:00Z", now()), contract
    )
    knew = only(demo.search("Northwind payment terms", now(), known_before), contract)
    demo.say("  today:")
    show(demo, current)
    demo.say("  as of 2026-04-01 (valid_at):")
    show(demo, then)
    demo.say(f"  as known at {known_before[:19]} (known_at), before the correction:")
    show(demo, knew)
    if not ("45" in current["claim"]["quote"] and current["source"]["revision"] == "2"):
        fail("current answer is not revision 2")
    if not ("30" in then["claim"]["quote"] and then["source"]["revision"] == "1"):
        fail("as-of answer is not revision 1")
    if not ("30" in knew["claim"]["quote"] and knew["source"]["revision"] == "1"):
        fail("as-known answer is not revision 1")

    demo.say("5. Forget the meeting notes")
    only(demo.search("pilot budget Dana", now(), now()), notes)
    demo.call("DELETE", f"{NS}/sources/{notes}")
    if any(
        f["source"]["ref"] == notes
        for f in demo.search("pilot budget Dana", now(), now())
    ):
        fail("forgotten document still searchable")
    if demo.call("GET", f"{NS}/sources/{notes}", ok404=True) is not None:
        fail("forgotten original still readable")
    demo.say("  erased: no search hit, original returns 404")

    demo.say("6. Same questions through remnexa-mcp (memory_search)")
    answer = asyncio.run(mcp_ask(args.base, args.key_file, "Northwind payment terms"))
    show(demo, only(answer["facts"], contract))
    if only(answer["facts"], contract)["source"]["revision"] != "2":
        fail("MCP answer is not the current revision")
    gone = asyncio.run(mcp_ask(args.base, args.key_file, "pilot budget Dana"))
    if any(f["source"]["ref"] == notes for f in gone["facts"]):
        fail("MCP still returns the forgotten document")
    demo.say(f"  forgotten notes via MCP: no facts from {notes}")

    demo.say("7. Activity trail: what happened with a contract over the week")
    deal = activity(demo, run)

    if args.claude:
        demo.say("8. Claude Code with the Remnexa MCP server")
        reply = claude_ask(
            args.base,
            args.key_file,
            "Use the remnexa memory_search tool: what payment terms did "
            "Northwind Logistics agree to? Quote the source and its revision. "
            "Answer in two sentences.",
        )
        demo.say("  " + reply.replace("\n", "\n  "))
        if "45" not in reply:
            fail("Claude Code answer does not contain the current term")
        story = claude_ask(
            args.base,
            args.key_file,
            f"Use the remnexa memory_search tool: what happened with the supply "
            f"contract {deal} over the last week? List the events in time order "
            "with their dates, one line each.",
        )
        demo.say("  " + story.replace("\n", "\n  "))
        if "sign" not in story.lower() or "21" not in story:
            fail("Claude Code trail misses the signing or the edit")

    demo.say("PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
