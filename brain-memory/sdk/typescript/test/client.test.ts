import { test } from "node:test";
import assert from "node:assert/strict";
import { inspect } from "node:util";
import {
  Remnexa,
  RemnexaError,
  APIConnectionError,
  AuthenticationError,
  PermissionDeniedError,
  NotFoundError,
  ConflictError,
  UnprocessableEntityError,
  InternalServerError,
  RateLimitError,
  evidenceRef,
} from "../src/index.ts";
import { findJob } from "../src/client.ts";

type Handler = (req: { url: URL; method: string; headers: Headers; body: any }) => Response | Promise<Response>;

const json = (status: number, body: unknown, headers: Record<string, string> = {}) =>
  new Response(body === undefined ? null : JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json", ...headers },
  });

function make(handler: Handler, opts: Record<string, unknown> = {}) {
  const calls: { url: URL; method: string; body: any }[] = [];
  const fakeFetch = (async (input: URL, init: RequestInit) => {
    const req = {
      url: new URL(String(input)),
      method: init.method ?? "GET",
      headers: new Headers(init.headers),
      body: init.body ? JSON.parse(String(init.body)) : undefined,
    };
    calls.push(req);
    return handler(req);
  }) as typeof fetch;
  const rx = new Remnexa({ apiKey: "sk-test", baseURL: "http://x.test/", namespace: "project", fetch: fakeFetch, ...opts });
  return { rx, calls };
}

test("requires an API key", () => {
  const saved = process.env.REMNEXA_API_KEY;
  delete process.env.REMNEXA_API_KEY;
  try {
    assert.throws(() => new Remnexa({}), RemnexaError);
  } finally {
    if (saved !== undefined) process.env.REMNEXA_API_KEY = saved;
  }
});

test("reads key, URL and namespace from env", () => {
  process.env.REMNEXA_API_KEY = "sk-env";
  process.env.REMNEXA_BASE_URL = "http://env.test///";
  process.env.REMNEXA_NAMESPACE = "envns";
  try {
    const rx = new Remnexa();
    assert.equal(rx.baseURL, "http://env.test");
    assert.equal(rx.namespace, "envns");
  } finally {
    delete process.env.REMNEXA_API_KEY;
    delete process.env.REMNEXA_BASE_URL;
    delete process.env.REMNEXA_NAMESPACE;
  }
});

test("never leaks the key when logged", () => {
  const { rx } = make(() => json(200, {}));
  assert.ok(!inspect(rx).includes("sk-test"));
  assert.ok(!JSON.stringify(rx).includes("sk-test"));
});

test("add uses /journal with auth headers and UTC event_time", async () => {
  const { rx, calls } = make(() => json(200, { identifier: "job-1", state: "pending" }));
  const job = await rx.memory.add("msg-1", "Lev owns Project Orion.", { eventTime: new Date("2026-03-01T10:00:00+03:00") });
  assert.equal(job.identifier, "job-1");
  const [c] = calls;
  assert.equal(c.method, "PUT");
  assert.equal(c.url.pathname, "/v1/namespaces/project/journal/msg-1");
  assert.deepEqual(c.body, { revision: 1, text: "Lev owns Project Orion.", event_time: "2026-03-01T07:00:00.000Z" });
});

test("add with process:false uses /sources and default event_time is now", async () => {
  const { rx, calls } = make(() => json(200, {}));
  await rx.memory.add("m", "t", { process: false, revision: 2 });
  assert.equal(calls[0].url.pathname, "/v1/namespaces/project/sources/m");
  assert.equal(calls[0].body.revision, 2);
  assert.ok(Math.abs(Date.parse(calls[0].body.event_time) - Date.now()) < 5000);
});

test("search maps camelCase options and omits unset ones", async () => {
  const { rx, calls } = make(() => json(200, { facts: [], conflicts: [], channels: [] }));
  const out = await rx.memory.search("Who owns Project Orion?", { maxItems: 8 });
  assert.deepEqual(out.facts, []);
  const b = calls[0].body;
  assert.equal(calls[0].url.pathname, "/v1/namespaces/project/search");
  assert.equal(b.max_items, 8);
  assert.ok(!("semantic" in b));
  assert.ok(b.valid_at.endsWith("Z") && b.known_at.endsWith("Z"));
});

test("ask wraps the time cut and extra query fields", async () => {
  const { rx, calls } = make(() => json(200, { generation: 1 }));
  await rx.memory.ask("Who owns it?", { validAt: "2026-01-01T00:00:00Z", query: { topic: "orion" } });
  const b = calls[0].body;
  assert.ok(calls[0].url.pathname.endsWith("/remember"));
  assert.equal(b.query.topic, "orion");
  assert.equal(b.query.valid_at, "2026-01-01T00:00:00Z");
});

test("timeline sends query params", async () => {
  const { rx, calls } = make(() => json(200, {}));
  await rx.memory.timeline({ start: "2026-01-01T00:00:00Z", end: new Date("2026-02-01T00:00:00Z") });
  const p = calls[0].url.searchParams;
  assert.equal(p.get("start"), "2026-01-01T00:00:00Z");
  assert.equal(p.get("end"), "2026-02-01T00:00:00.000Z");
  assert.ok(p.get("known_at"));
});

test("invalid Date is rejected before sending", async () => {
  const { rx, calls } = make(() => json(200, {}));
  await assert.rejects(() => rx.memory.search("x", { validAt: new Date("nope") }), RemnexaError);
  assert.equal(calls.length, 0);
});

test("path segments are escaped and per-call namespace wins", async () => {
  const { rx, calls } = make(() => json(200, {}));
  await rx.sources.get("a/b", { namespace: "other ns", revision: 3 });
  assert.ok(calls[0].url.href.includes("/v1/namespaces/other%20ns/sources/a%2Fb?revision=3"));
});

test("missing namespace raises", async () => {
  const { rx } = make(() => json(200, {}), { namespace: undefined });
  await assert.rejects(() => rx.jobs.list(), /No namespace/);
});

for (const [status, Cls, body] of [
  [401, AuthenticationError, { error: "invalid key" }],
  [403, PermissionDeniedError, { detail: "denied" }],
  [404, NotFoundError, { detail: "missing" }],
  [409, ConflictError, { error: "revision conflict" }],
  [422, UnprocessableEntityError, { detail: [{ msg: "bad" }] }],
  [500, InternalServerError, undefined],
] as const) {
  test(`maps ${status} to ${Cls.name}`, async () => {
    const { rx } = make(() => json(status, body, { "X-Request-ID": "r1" }), { maxRetries: 0 });
    const err = await rx.sources.get("a").catch((e) => e);
    assert.ok(err instanceof Cls);
    assert.equal(err.status, status);
    assert.equal(err.requestId, "r1");
    assert.equal(err.name, Cls.name);
  });
}

test("retries 503 honouring Retry-After, then succeeds", async () => {
  let n = 0;
  const { rx, calls } = make(() => (++n < 3 ? json(503, { error: "busy" }, { "Retry-After": "0" }) : json(200, [])));
  assert.deepEqual(await rx.jobs.list(), []);
  assert.equal(calls.length, 3);
});

test("gives up after maxRetries", async () => {
  const { rx, calls } = make(() => json(429, { error: "slow down" }, { "Retry-After": "0" }), { maxRetries: 2 });
  await assert.rejects(() => rx.jobs.list(), RateLimitError);
  assert.equal(calls.length, 3);
});

test("does not retry non-idempotent calls", async () => {
  const { rx, calls } = make(() => json(503, { error: "busy" }, { "Retry-After": "0" }));
  await assert.rejects(() => rx.resolutions.create({ a: 1 }));
  assert.equal(calls.length, 1);
});

test("does not retry 4xx like 409", async () => {
  const { rx, calls } = make(() => json(409, { error: "conflict" }));
  await assert.rejects(() => rx.memory.add("m", "t"), ConflictError);
  assert.equal(calls.length, 1);
});

test("network errors become APIConnectionError after retries", async () => {
  const { rx, calls } = make(
    () => {
      throw new TypeError("fetch failed");
    },
    { maxRetries: 1 },
  );
  // first retry delay is <=500ms with jitter
  const err = await rx.namespaces.list().catch((e) => e);
  assert.ok(err instanceof APIConnectionError);
  assert.ok(err.cause instanceof TypeError);
  assert.equal(calls.length, 2);
});

test("non-JSON error bodies are kept as text", async () => {
  const { rx } = make(() => new Response("bad gateway", { status: 400 }), { maxRetries: 0 });
  const err = await rx.namespaces.list().catch((e) => e);
  assert.equal(err.body, "bad gateway");
  assert.match(err.message, /400: bad gateway/);
});

test("methods.create and outcomes.create strip namespace from the body", async () => {
  const { rx, calls } = make(() => json(200, {}));
  await rx.methods.create({ identifier: "m1", source: {}, task: "t", plan: "p", conditions: ["c"], namespace: "x" });
  assert.equal(calls[0].url.pathname, "/v1/namespaces/x/methods");
  assert.ok(!("namespace" in calls[0].body) && !("previous" in calls[0].body));
});

test("iterHistory follows the cursor", async () => {
  const pages = [
    [{ identifier: "a", payload: { revision: 1 } }, { identifier: "b", payload: { revision: 2 } }],
    [{ identifier: "c", payload: { revision: 1 } }],
    [],
  ];
  let i = 0;
  const { rx, calls } = make(() => json(200, pages[i++]));
  const ids: string[] = [];
  for await (const e of rx.iterHistory()) ids.push(e.identifier as string);
  assert.deepEqual(ids, ["a", "b", "c"]);
  assert.equal(calls[1].url.searchParams.get("after_id"), "b");
  assert.equal(calls[1].url.searchParams.get("after_revision"), "2");
});

test("findJob pages, stops past the ID, and handles empty pages", () => {
  assert.deepEqual(findJob([{ identifier: "a" }, { identifier: "b" }], "z"), [undefined, "b"]);
  assert.deepEqual(findJob([{ identifier: "a" }, { identifier: "c" }], "b"), [undefined, undefined]);
  assert.deepEqual(findJob([], "a"), [undefined, undefined]);
  assert.equal(findJob([{ id: "x", state: "done" }], "x")[0]?.state, "done");
});

test("waitForJob scans past the first page and waits for a terminal state", async () => {
  let scans = 0;
  const { rx } = make(({ url }) => {
    const after = url.searchParams.get("after");
    if (!after) {
      scans++;
      return json(200, [{ identifier: "job-1", state: "succeeded" }]);
    }
    return json(200, [{ identifier: "job-9", state: scans < 2 ? "running" : "succeeded" }]);
  });
  const job = await rx.waitForJob("job-9", { pollMs: 1 });
  assert.equal(job.state, "succeeded");
  assert.equal(scans, 2);
});

test("waitForJob times out", async () => {
  const { rx } = make(() => json(200, [{ identifier: "j", state: "pending" }]));
  await assert.rejects(() => rx.waitForJob("j", { timeoutMs: 5, pollMs: 2 }), /not finished/);
});

test("evidenceRef copies the hash from a SourceEntry", () => {
  assert.deepEqual(evidenceRef({ identifier: "s", payload: { revision: 2 }, sha256: "ab" }), {
    source: "remnexa-upload",
    ref: "s",
    revision: "2",
    sha256: "ab",
  });
});

test("claims.search posts cited-claim query and exposes envelope guidance", async () => {
  const { rx, calls } = make((req) =>
    req.body.text === "deny"
      ? json(403, { error: "memory.denied", retryable: false, agent_action: "ask_operator" })
      : json(200, { outcome: "known_empty", hits: [] }),
  );
  const out = await rx.claims.search("payment", { documents: ["contract"], maxChars: 500 });
  assert.equal(out.outcome, "known_empty");
  assert.equal(calls[0].url.pathname, "/v1/namespaces/project/content/claims/search");
  assert.deepEqual(calls[0].body, { text: "payment", documents: ["contract"], max_chars: 500 });
  await assert.rejects(rx.claims.search("deny"), (e: unknown) => {
    assert.ok(e instanceof PermissionDeniedError);
    assert.equal(e.agentAction, "ask_operator");
    assert.equal(e.retryable, false);
    return true;
  });
});

test("claims.search sends minScore only when given", async () => {
  const { rx, calls } = make(() => json(200, { outcome: "below_threshold", hits: [], dropped_by_threshold: 2 }));
  await rx.claims.search("payment");
  const out = await rx.claims.search("payment", { minScore: 0.02 });
  assert.deepEqual(calls[0].body, { text: "payment" });
  assert.deepEqual(calls[1].body, { text: "payment", min_score: 0.02 });
  assert.equal(out.outcome, "below_threshold");
});
