import { test, expect, type Page, type BrowserContext } from "@playwright/test";
import { readFileSync } from "node:fs";
import { gzipSync } from "node:zlib";

declare global {
  interface Window {
    capture: import("../sdk").BrainCapture;
    captureStatus: import("../sdk").CaptureStatus;
    ready: boolean;
  }
}
async function signIn(context: BrowserContext, member = "alice") {
  const result = await context.request.post("/api/session", {
    headers: { Origin: "http://127.0.0.1:8823" },
    data: { member },
  });
  expect(result.ok()).toBeTruthy();
  return result.json();
}
async function fixture(page: Page, maxEvents = 500, maxBytes = 1048576) {
  await page.route("**/capture-fixture", (route) =>
    route.fulfill({
      contentType: "text/html",
      body: `<html lang="en"><body>
  <button id="approved" data-brain-action="task.open" data-brain-object="release-notes">Open private record text</button>
  <div data-brain-private><button id="private" data-brain-action="task.save">private content</button></div>
  <form data-brain-action="task.form" onsubmit="event.preventDefault()"><input type="password" id="password"><textarea id="text"></textarea><button type="submit">Submit form</button></form>
  <select data-brain-field="state"><option>open</option><option>completed</option><option>secret-value</option></select>
  <script type="module">import {BrainCapture} from '/sdk/capture.js';window.capture=await BrainCapture.initialize({maxEvents:${maxEvents},maxBytes:${maxBytes}});window.capture.onStatus(s=>window.captureStatus=s);window.ready=true;</script></body></html>`,
    }),
  );
  await page.goto("/capture-fixture");
  await expect.poll(() => page.evaluate(() => window.ready)).toBeTruthy();
  await page.evaluate(() => window.capture.attachObject("release-notes"));
}
async function snapshot(page: Page) {
  return page.evaluate(async () => {
    const db = await new Promise<IDBDatabase>((resolve, reject) => {
      const r = indexedDB.open("remnexa-capture-v1", 1);
      r.onsuccess = () => resolve(r.result);
      r.onerror = () => reject(r.error);
    });
    try {
      return await new Promise<import("../sdk/queue").QueueState[]>(
        (resolve, reject) => {
          const r = db.transaction("streams").objectStore("streams").getAll();
          r.onsuccess = () => resolve(r.result);
          r.onerror = () => reject(r.error);
        },
      );
    } finally {
      db.close();
    }
  });
}
async function track(page: Page, count = 1) {
  await page.evaluate(async (n) => {
    for (let i = 0; i < n; i++)
      await window.capture.track("ui.element_activated", {
        label: "task.open",
      });
  }, count);
}
async function readLedger(context: BrowserContext, csrf: string) {
  const response = await context.request.post("/api/memory/timeline", {
    headers: { Origin: "http://127.0.0.1:8823", "X-CSRF-Token": csrf },
    data: {
      start: "2020-01-01T00:00:00Z",
      end: "2100-01-01T00:00:00Z",
      known_at: new Date().toISOString(),
      limit: 100,
    },
  });
  expect(response.ok()).toBeTruthy();
  return response.json();
}

test("B03 offline delivery survives reload and two tabs without duplicate effects", async ({
  page,
  context,
}) => {
  const session = await signIn(context);
  let unavailable = true,
    loseResponse = true;
  await context.route("**/api/capture", async (route) => {
    if (unavailable) {
      await route.abort("internetdisconnected");
      return;
    }
    if (loseResponse) {
      loseResponse = false;
      await route.fetch();
      await route.abort("failed");
      return;
    }
    await route.continue();
  });
  await fixture(page);
  await track(page, 4);
  const before = (await snapshot(page))[0]!;
  expect(before.events).toHaveLength(4);
  await page.reload();
  await expect.poll(() => page.evaluate(() => window.ready)).toBeTruthy();
  expect((await snapshot(page))[0]!.events.map((e) => e.event_id)).toEqual(
    before.events.map((e) => e.event_id),
  );
  const other = await context.newPage();
  await fixture(other);
  await track(other, 3);
  expect((await snapshot(page))[0]!.events).toHaveLength(7);
  unavailable = false;
  await Promise.all([
    page.evaluate(() => window.capture.flush()),
    other.evaluate(() => window.capture.flush()),
  ]);
  await expect
    .poll(async () => (await snapshot(page))[0]?.events.length, {
      timeout: 12000,
    })
    .toBe(0);
  const ledger = await readLedger(context, session.csrf);
  const ids = new Set(
    before.events.map((e) => session.epoch + "-" + e.event_id),
  );
  expect(
    ledger.entries.filter((e: any) => ids.has(e.payload.event_id)),
  ).toHaveLength(4);
  expect((await snapshot(page))[0]!.accepted).toBe(7);
});

test("B03 bounded overflow and retryable receipts retain exact observations", async ({
  page,
  context,
}) => {
  const session = await signIn(context);
  let retryable = true;
  await context.route("**/api/capture", async (route) => {
    if (retryable) {
      const b = route.request().postDataJSON();
      await route.fulfill({
        json: b.batch.events.map((e: any) => ({
          event_id: session.epoch + "-" + e.event_id,
          status: "retryable",
        })),
      });
    } else await route.continue();
  });
  await fixture(page, 3, 2048);
  await track(page, 6);
  await page.evaluate(() => window.capture.flush());
  const pending = (await snapshot(page))[0]!;
  expect(pending.events).toHaveLength(3);
  expect(pending.dropped).toBe(3);
  expect(pending.bytes).toBeLessThanOrEqual(2048);
  expect(await page.evaluate(() => window.captureStatus.mode)).toBe("offline");
  retryable = false;
  await page.evaluate(() => window.capture.flush());
  expect((await snapshot(page))[0]!.events).toHaveLength(0);
  expect((await snapshot(page))[0]!.accepted).toBe(3);
});

test("B04 capture privacy excludes DOM, secrets and unsupported fields before storage", async ({
  page,
  context,
}) => {
  await signIn(context);
  await context.route("**/api/capture", (r) => r.abort());
  await fixture(page);
  const sentinel = "SECRET_SENTINEL_unsafe_text";
  await page.fill("#password", sentinel);
  await page.fill("#text", sentinel);
  await page.click("#private");
  await page.evaluate(async () => {
    const module = await import("/sdk/capture.js");
    if ((await module.BrainCapture.initialize()) !== window.capture)
      throw new Error("Duplicate SDK");
  });
  await page.click("#approved");
  await page.getByRole("button", { name: "Submit form" }).click();
  await page.selectOption("select", "secret-value");
  await page.evaluate(async (text) => {
    await window.capture.track("ui.element_activated", {
      label: "task.open",
      detail: text,
    } as any);
    await window.capture.track("business.record_updated" as any, {
      label: "task.save",
    });
    await window.capture.track("ui.page_viewed", {
      label: "page.view",
      route: "/tasks?token=" + text,
    });
    history.pushState({}, "", "/tasks?token=" + text + "#private");
  }, sentinel);
  await expect
    .poll(async () => (await snapshot(page))[0]!.events.length)
    .toBe(4);
  const rows = await snapshot(page);
  const raw = JSON.stringify(rows);
  expect(raw).not.toContain(sentinel);
  expect(raw).not.toContain("secret-value");
  expect(raw).not.toContain("private content");
  expect(raw).not.toContain("Open private");
  expect(rows[0]!.excluded).toBe(3);
  expect(
    rows[0]!.events.filter((e) => e.event_type === "ui.element_activated"),
  ).toHaveLength(2);
  expect(
    rows[0]!.events.find((e) => e.event_type === "ui.page_viewed")?.data.route,
  ).toBe("/tasks");
});

test("B04 session switch purges old queue across tabs and never reassigns it", async ({
  page,
  context,
}) => {
  const alice = await signIn(context);
  await context.route("**/api/capture", (r) => r.abort());
  await fixture(page);
  await track(page, 2);
  const other = await context.newPage();
  await fixture(other);
  const bob = await signIn(context, "bob");
  await other.evaluate(() => window.capture.sessionChanged());
  await expect
    .poll(async () => (await snapshot(page)).map((s) => s.epoch))
    .toEqual([bob.epoch]);
  await expect
    .poll(() => page.evaluate(() => window.captureStatus.dropped))
    .toBe(2);
  await context.unroute("**/api/capture");
  await page.evaluate(() => {
    window.capture.attachObject("quality-check");
    return window.capture.track("ui.element_activated", { label: "task.open" });
  });
  await page.evaluate(() => window.capture.flush());
  const ledger = await readLedger(context, bob.csrf);
  expect(
    ledger.entries.some((e: any) => e.payload.event_id.startsWith(alice.epoch)),
  ).toBeFalsy();
  expect(
    ledger.entries
      .filter((e: any) => e.payload.event_id.startsWith(bob.epoch))
      .every((e: any) => e.person_id === "bob"),
  ).toBeTruthy();
});

test("B05 connected task workflow persists, handles conflict and exposes exact evidence", async ({
  page,
  context,
}) => {
  const session = await signIn(context);
  const errors: string[] = [];
  page.on("pageerror", (e) => errors.push(e.message));
  await page.goto("/");
  await page.getByRole("button", { name: /Prepare release notes/ }).click();
  const initialTasks = await context.request
    .get("/api/tasks")
    .then((r) => r.json());
  const initial = initialTasks.find(
    (t: any) => t.identifier === "release-notes",
  );
  const state = initial.state === "completed" ? "in_progress" : "completed";
  await page.getByLabel("Current state").selectOption(state);
  await page.getByRole("button", { name: "Save task state" }).click();
  await expect(page.getByRole("status")).toContainText(
    "committed and delivered",
  );
  await page.reload();
  await page.getByRole("button", { name: /Prepare release notes/ }).click();
  await expect(page.getByLabel("Current state")).toHaveValue(state);
  await page.getByRole("button", { name: "Work memory" }).click();
  await expect(page.getByText("Backend result").first()).toBeVisible();
  await page.getByRole("button", { name: "View evidence" }).first().click();
  await expect(page.getByRole("dialog")).toContainText("sha256");
  await page.keyboard.press("Escape");
  await expect(page.getByRole("dialog")).not.toBeVisible();
  await page.getByRole("button", { name: /^Tasks/ }).click();
  await page.getByLabel("Current state").selectOption("open");
  await context.request.post("/api/tasks/release-notes", {
    headers: { Origin: "http://127.0.0.1:8823", "X-CSRF-Token": session.csrf },
    data: {
      operation_id: crypto.randomUUID(),
      revision: initial.revision + 1,
      state: "open",
    },
  });
  await page.getByRole("button", { name: "Save task state" }).click();
  await expect(page.getByRole("alert")).toContainText("changed elsewhere");
  await page.getByRole("button", { name: "Reload tasks" }).click();
  await page.getByLabel("Current state").selectOption("in_progress");
  await page.route("**/api/tasks/release-notes", (r) =>
    r.fulfill({ status: 503, json: { error: "test-unavailable" } }),
  );
  await page.getByRole("button", { name: "Save task state" }).click();
  await expect(page.getByRole("alert")).toContainText("(503)");
  const finalTasks = await context.request
    .get("/api/tasks")
    .then((r) => r.json());
  expect(
    finalTasks.find((t: any) => t.identifier === "release-notes").state,
  ).toBe("open");
  expect(errors).toEqual([]);
  await page.setViewportSize({ width: 390, height: 844 });
  expect(
    await page.evaluate(() => document.documentElement.scrollWidth),
  ).toBeLessThanOrEqual(390);
});

test("B06 CLI and budgets: SDK is bounded and measures capture overhead", async ({
  page,
  context,
}, testInfo) => {
  await signIn(context);
  await context.route("**/api/capture", (r) => r.abort());
  await fixture(page);
  const devtools = await context.newCDPSession(page);
  await devtools.send("Performance.enable");
  const beforeMetrics = await devtools.send("Performance.getMetrics");
  const durations = await page.evaluate(async () => {
    const values: number[] = [];
    for (let i = 0; i < 100; i++) {
      const start = performance.now();
      await window.capture.track("ui.element_activated", {
        label: "task.open",
      });
      values.push(performance.now() - start);
    }
    return values.sort((a, b) => a - b);
  });
  const size = readFileSync("dist/sdk/capture.js");
  const row = (await snapshot(page))[0]!;
  const afterMetrics = await devtools.send("Performance.getMetrics");
  const metric = (data: typeof beforeMetrics, name: string) =>
    data.metrics.find((m) => m.name === name)?.value ?? 0;
  const report = {
    browser: await context.browser()!.version(),
    platform: process.platform + "/" + process.arch,
    rendererTaskDeltaMs:
      (metric(afterMetrics, "TaskDuration") -
        metric(beforeMetrics, "TaskDuration")) *
      1000,
    jsHeapDeltaBytes:
      metric(afterMetrics, "JSHeapUsedSize") -
      metric(beforeMetrics, "JSHeapUsedSize"),
    events: 100,
    queueBytes: row.bytes,
    sdkBytes: size.length,
    sdkGzip: gzipSync(size).length,
    medianMs: durations[50],
    p95Ms: durations[95],
    maxMs: durations[99],
  };
  await testInfo.attach("capture-budget.json", {
    body: JSON.stringify(report, null, 2),
    contentType: "application/json",
  });
  console.log("CAPTURE_BUDGET", JSON.stringify(report));
  expect(size.length).toBeLessThan(25000);
  expect(gzipSync(size).length).toBeLessThan(10000);
  expect(row.bytes).toBeLessThan(1048576);
  expect(durations[95]).toBeLessThan(100);
});

test("B04 explicit pause survives reload and propagates to another tab", async ({
  page,
  context,
}) => {
  await signIn(context);
  await context.route("**/api/capture", (r) => r.abort());
  await fixture(page);
  const other = await context.newPage();
  await fixture(other);
  await page.evaluate(() => window.capture.pause());
  await expect
    .poll(() => other.evaluate(() => window.captureStatus.mode))
    .toBe("paused");
  await track(page, 2);
  await track(other, 2);
  expect((await snapshot(page))[0]!.events).toHaveLength(0);
  await page.reload();
  await expect.poll(() => page.evaluate(() => window.ready)).toBeTruthy();
  expect(await page.evaluate(() => window.captureStatus.mode)).toBe("paused");
  await page.evaluate(() => window.capture.resume());
  await expect
    .poll(() => other.evaluate(() => window.captureStatus.mode))
    .toBe("active");
});

test("B05 host response loss retries the same committed operation", async ({
  page,
  context,
}) => {
  await signIn(context);
  await page.goto("/");
  await page
    .getByRole("button", { name: /Verify the deployment checklist/ })
    .click();
  const rows = await context.request.get("/api/tasks").then((r) => r.json());
  const initial = rows.find((r: any) => r.identifier === "quality-check");
  await page
    .getByLabel("Current state")
    .selectOption(initial.state === "completed" ? "in_progress" : "completed");
  let lose = true;
  await page.route("**/api/tasks/quality-check", async (route) => {
    if (lose) {
      lose = false;
      await route.fetch();
      await route.abort();
    } else await route.continue();
  });
  await page.getByRole("button", { name: "Save task state" }).click();
  await expect(page.getByRole("alert")).toBeVisible();
  await page.getByRole("button", { name: "Save task state" }).click();
  await expect(page.getByRole("status")).toContainText(
    "committed and delivered",
  );
  const final = await context.request.get("/api/tasks").then((r) => r.json());
  expect(
    final.find((r: any) => r.identifier === "quality-check").revision,
  ).toBe(initial.revision + 1);
});

test("B04 delayed evidence cannot reopen after another tab changes identity", async ({
  page,
  context,
}) => {
  await signIn(context);
  await page.goto("/");
  await page.getByRole("button", { name: /Prepare release notes/ }).click();
  await page.getByRole("button", { name: "Sync memory" }).click();
  await page.getByRole("button", { name: "Work memory" }).click();
  let release: () => void = () => {};
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  let evidenceFetched = false;
  await page.route("**/api/memory/originals/*", async (route) => {
    const result = await route.fetch();
    evidenceFetched = true;
    await gate;
    await route.fulfill({ response: result });
  });
  await page.getByRole("button", { name: "View evidence" }).first().click();
  await expect.poll(() => evidenceFetched).toBeTruthy();
  const other = await context.newPage();
  await fixture(other);
  await signIn(context, "bob");
  await other.evaluate(() => window.capture.sessionChanged());
  await expect(page.getByText("Bob Chen · Shared project tasks")).toBeVisible();
  release();
  await expect(page.getByRole("alert")).toContainText(
    "previous response has been discarded",
  );
  await expect(page.getByRole("dialog")).not.toBeVisible();
});

test("C08 explicit message revisions survive lost acknowledgements and stay scoped", async ({
  page,
  context,
}) => {
  await signIn(context);
  let identifier = "",
    lose = true;
  await page.route("**/api/messages/*", async (route) => {
    if (route.request().method() !== "PUT") return route.continue();
    identifier = new URL(route.request().url()).pathname.split("/").at(-1)!;
    if (lose) {
      lose = false;
      await route.fetch();
      return route.abort("failed");
    }
    return route.continue();
  });
  await page.goto("/");
  await page.getByRole("button", { name: "Messages", exact: true }).click();
  const note = "Decision: launch after the customer review.";
  await page.getByLabel("Message to retain").fill(note);
  // The explicit message is not in the automatic UI-event queue while typing.
  expect(JSON.stringify(await snapshot(page))).not.toContain(note);
  await page.getByRole("button", { name: "Save message", exact: true }).click();
  await expect(
    page.getByRole("button", { name: "Retry same message" }),
  ).toBeVisible();
  await page.getByRole("button", { name: "Retry same message" }).click();
  await expect(
    page.getByRole("status").filter({ hasText: "Revision 1 saved" }),
  ).toBeVisible();
  await page
    .getByLabel("Message to retain")
    .fill("Decision: launch after two customer reviews.");
  await page.getByRole("button", { name: "Save new revision" }).click();
  await expect(
    page.getByRole("status").filter({ hasText: "Revision 2 saved" }),
  ).toBeVisible();
  const original = await context.request.get(
    `/api/messages/${identifier}/revisions/1`,
  );
  expect(original.ok()).toBeTruthy();
  const body = await original.json();
  expect(body.original.payload.text).toBe(note);
  expect(body.original.payload.author).toBe("alice");
  await page.reload();
  expect(
    (await context.request.get(`/api/messages/${identifier}/revisions/2`)).ok(),
  ).toBeTruthy();
  const bob = await signIn(context, "bob");
  expect(
    (
      await context.request.get(`/api/messages/${identifier}/revisions/1`)
    ).status(),
  ).toBe(403);
  const forged = await context.request.put(`/api/messages/${identifier}`, {
    headers: { Origin: "http://127.0.0.1:8823", "X-CSRF-Token": bob.csrf },
    data: {
      epoch: bob.epoch,
      revision: 1,
      sent_at: new Date().toISOString(),
      text: "Example",
      author: "alice",
    },
  });
  expect(forged.status()).toBe(422);
});

test("C08 captureMessage requires opt-in and discards a delayed former-session response", async ({
  page,
  context,
}) => {
  await signIn(context);
  await fixture(page);
  expect(
    await page.evaluate(async () => {
      try {
        await window.capture.captureMessage({
          identifier: crypto.randomUUID(),
          revision: 1,
          sent_at: new Date().toISOString(),
          text: "Explicit note",
        });
        return "unexpected";
      } catch {
        return "disabled";
      }
    }),
  ).toBe("disabled");
  await page.unroute("**/capture-fixture");
  await page.route("**/message-fixture", (route) =>
    route.fulfill({
      contentType: "text/html",
      body: `<script type="module">import {BrainCapture} from '/sdk/capture.js'; window.capture=await BrainCapture.initialize({captureMessages:true}); window.ready=true;</script>`,
    }),
  );
  await page.goto("/message-fixture");
  await expect.poll(() => page.evaluate(() => window.ready)).toBeTruthy();
  let release: (() => void) | undefined;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  let committed = false;
  await page.route("**/api/messages/*", async (route) => {
    const result = await route.fetch();
    committed = true;
    await gate;
    await route.fulfill({ response: result });
  });
  const result = page.evaluate(async () => {
    try {
      await window.capture.captureMessage({
        identifier: crypto.randomUUID(),
        revision: 1,
        sent_at: new Date().toISOString(),
        text: "Private Alice original",
      });
      return "unexpected";
    } catch (error) {
      return String(error);
    }
  });
  await expect.poll(() => committed).toBeTruthy();
  await signIn(context, "bob");
  release!();
  expect(await result).toContain("previous message response discarded");
});
