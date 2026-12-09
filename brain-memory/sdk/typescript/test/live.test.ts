/**
 * Live integration tests against a running Remnexa server.
 *
 * Skipped unless REMNEXA_LIVE_URL and REMNEXA_LIVE_KEY_FILE are set:
 *
 *   REMNEXA_LIVE_URL=http://127.0.0.1:8812 \
 *   REMNEXA_LIVE_KEY_FILE=~/remnexa-local/secrets/application.token \
 *   npm run test:live
 *
 * Extraction needs `remnexa worker` + a local model; set REMNEXA_LIVE_EXTRACT=1.
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { homedir } from "node:os";
import {
  Remnexa,
  AuthenticationError,
  ConflictError,
  NotFoundError,
  PermissionDeniedError,
  UnprocessableEntityError,
  evidenceRef,
} from "../src/index.ts";

const URL_ = process.env.REMNEXA_LIVE_URL;
const KEY_FILE = process.env.REMNEXA_LIVE_KEY_FILE;
const NS = process.env.REMNEXA_LIVE_NAMESPACE ?? "default";
const EXTRACT = process.env.REMNEXA_LIVE_EXTRACT === "1";
const skip = !(URL_ && KEY_FILE) && "live server not configured";

const key = () => readFileSync(KEY_FILE!.replace(/^~/, homedir()), "utf8").trim();
const id = (p: string) => `${p}-${randomUUID().replaceAll("-", "").slice(0, 12)}`;
const rx = skip ? (undefined as unknown as Remnexa) : new Remnexa({ apiKey: key(), baseURL: URL_, namespace: NS });

test("namespaces lists default with limits", { skip }, async () => {
  const data = await rx.namespaces.list();
  assert.ok(data.namespaces.includes(NS));
  assert.equal(data.limits.source_text_chars_per_event, 20000);
});

test("source put: replay, 409 conflict, revisions", { skip }, async () => {
  const sid = id("live-src");
  const at = "2026-10-22T09:00:00Z";
  const first = await rx.memory.add(sid, "Lev owns Project Orion.", { process: false, eventTime: at });
  assert.equal(first.identifier, sid);
  const again = await rx.memory.add(sid, "Lev owns Project Orion.", { process: false, eventTime: at });
  assert.equal(again.sha256, first.sha256);
  const err = await rx.memory.add(sid, "Someone else owns it.", { process: false, eventTime: at }).catch((e) => e);
  assert.ok(err instanceof ConflictError);
  assert.ok(err.requestId);
  await rx.memory.add(sid, "Lev and Maya co-own Project Orion.", { revision: 2, process: false, eventTime: at });
  assert.equal((await rx.sources.get(sid, { revision: 1 })).payload.text, "Lev owns Project Orion.");
  assert.equal((await rx.sources.get(sid)).payload.revision, 2);
  const revs: number[] = [];
  for await (const e of rx.iterHistory()) if (e.identifier === sid) revs.push((e.payload as any).revision);
  assert.deepEqual(revs, [1, 2]);
});

test("journal returns a job that is listed", { skip }, async () => {
  const job = await rx.memory.add(id("live-job"), "Nora approved the Q3 budget.", { eventTime: "2026-09-01T10:00:00Z" });
  assert.ok(job.identifier.startsWith("job-"));
  assert.ok(["pending", "running", "completed"].includes(job.state));
  let after: string | undefined;
  let found = false;
  for (;;) {
    const page = await rx.jobs.list({ after });
    if (!page.length) break;
    if (page.some((j: any) => j.identifier === job.identifier)) found = true;
    after = page[page.length - 1].identifier;
  }
  assert.ok(found);
});

test("delete then get is 404", { skip }, async () => {
  const sid = id("live-del");
  await rx.memory.add(sid, "Temporary note.", { process: false });
  await rx.sources.delete(sid);
  await assert.rejects(() => rx.sources.get(sid), NotFoundError);
});

test("search shape without facts", { skip }, async () => {
  const hits = await rx.memory.search(`zzz-no-such-thing-${randomUUID()}`, { maxItems: 3, semantic: false });
  for (const f of ["facts", "conflicts", "insufficient_evidence", "degraded", "truncated"]) assert.ok(f in hits, f);
  assert.deepEqual(hits.facts, []);
  assert.equal(hits.insufficient_evidence, true);
});

test("future known_at is rejected", { skip }, async () => {
  await assert.rejects(
    () => rx.memory.search("x", { knownAt: new Date(Date.now() + 2 * 86_400_000) }),
    UnprocessableEntityError,
  );
});

test("invalid source id is rejected", { skip }, async () => {
  const err = await rx.memory.add("bad id!", "x", { process: false }).catch((e) => e);
  assert.ok(err instanceof UnprocessableEntityError || err instanceof NotFoundError);
});

test("bad key is 401", { skip }, async () => {
  const bad = new Remnexa({ apiKey: "application.wrong", baseURL: URL_, namespace: NS, maxRetries: 0 });
  await assert.rejects(() => bad.namespaces.list(), AuthenticationError);
});

test("foreign namespace is denied", { skip }, async () => {
  const err = await rx.memory.search("x", { namespace: `not-granted-${randomUUID().slice(0, 6)}` }).catch((e) => e);
  assert.ok(err instanceof PermissionDeniedError || err instanceof NotFoundError);
});

test("method becomes selectable only after an outcome", { skip }, async () => {
  const sid = id("live-runbook");
  await rx.memory.add(sid, "Deploy the API with blue-green rollout. Rollout passed health checks.", { process: false });
  const ref = evidenceRef(await rx.sources.get(sid));
  const mid = id("method");
  const conditions = ["typescript", id("cond")];
  await rx.methods.create({ identifier: mid, source: ref, task: "deploy api", plan: "blue-green rollout", conditions });
  const before = await rx.methods.select(conditions);
  await rx.outcomes.create({
    identifier: id("outcome"),
    source: ref,
    method_id: mid,
    task: "deploy api",
    actions: ["blue-green rollout"],
    conditions,
    result: "passed",
    quote: "Rollout passed health checks.",
  });
  const after = await rx.methods.select(conditions);
  assert.ok(!JSON.stringify(before.selected ?? before.method ?? "").includes(mid));
  assert.ok(JSON.stringify(after).includes(mid));
});

test("extraction then quoted temporal search", { skip: skip || (!EXTRACT && "set REMNEXA_LIVE_EXTRACT=1"), timeout: 400_000 }, async () => {
  const project = `Orion${randomUUID().slice(0, 6)}`;
  const text = `Since Oct 22, Lev owns Project ${project}.`;
  const sid = id("live-x");
  const job = await rx.memory.add(sid, text, { eventTime: "2026-10-22T09:00:00Z" });
  const done = await rx.waitForJob(job.identifier, { timeoutMs: 300_000, pollMs: 2000 });
  assert.equal(done.state, "completed", JSON.stringify(done));
  const hits = await rx.memory.search(`Who owns Project ${project}?`, { maxItems: 10 });
  const ours = hits.facts.filter((f: any) => JSON.stringify(f.source).includes(sid));
  assert.ok(ours.length, JSON.stringify(hits));
  for (const f of ours) assert.ok(text.includes(f.claim.quote));
  const past = await rx.memory.search(`Who owns Project ${project}?`, {
    validAt: "2026-10-01T00:00:00Z",
    knownAt: "2026-10-01T00:00:00Z",
  });
  assert.ok(!past.facts.some((f: any) => JSON.stringify(f.source).includes(sid)));
});
