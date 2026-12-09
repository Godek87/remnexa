import {
  test,
  expect,
  chromium,
  type BrowserContext,
  type Page,
} from "@playwright/test";
import { resolve } from "node:path";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";

const origin = "http://127.0.0.1:8823";
type Session = { epoch: string; csrf: string };
type Entry = {
  producer: string;
  payload: { event_id: string; data: { label: string } };
};
async function login(
  context: BrowserContext,
  member: string,
): Promise<Session> {
  const response = await context.request.post(origin + "/api/session", {
    headers: { Origin: origin },
    data: { member },
  });
  expect(response.ok()).toBeTruthy();
  return response.json();
}
async function timeline(
  context: BrowserContext,
  session: Session,
): Promise<Entry[]> {
  const response = await context.request.post(origin + "/api/memory/timeline", {
    headers: { Origin: origin, "X-CSRF-Token": session.csrf },
    data: {
      start: "2020-01-01T00:00:00Z",
      end: "2040-01-01T00:00:00Z",
      known_at: new Date().toISOString(),
      limit: 100,
    },
  });
  expect(response.ok()).toBeTruthy();
  const value = await response.json();
  return (value.entries as Entry[]).filter(
    (e) => e.producer === "host-extension",
  );
}
async function status(popup: Page): Promise<{
  pending: number;
  accepted: number;
  dropped: number;
  enabled: boolean;
}> {
  return popup.evaluate(async () => {
    const api = (
      globalThis as unknown as {
        chrome: {
          runtime: {
            sendMessage(m: unknown): Promise<{
              pending: number;
              accepted: number;
              dropped: number;
              enabled: boolean;
            }>;
          };
        };
      }
    ).chrome;
    return api.runtime.sendMessage({ type: "status" });
  });
}
async function queue(popup: Page): Promise<unknown[]> {
  return popup.evaluate(
    () =>
      new Promise<unknown[]>((resolve, reject) => {
        const request = indexedDB.open("remnexa-capture-v1", 1);
        request.onerror = () => reject(new Error("storage failed"));
        request.onsuccess = () => {
          const db = request.result;
          const read = db
            .transaction("streams")
            .objectStore("streams")
            .getAll();
          read.onsuccess = () => {
            db.close();
            resolve(read.result as unknown[]);
          };
          read.onerror = () => {
            db.close();
            reject(new Error("read failed"));
          };
        };
      }),
  );
}

async function setup() {
  const directory = await mkdtemp(resolve(tmpdir(), "brain-memory-mv3-"));
  const extension = resolve("dist/extension");
  const context = await chromium.launchPersistentContext(directory, {
    channel: "chromium",
    headless: true,
    args: [
      `--disable-extensions-except=${extension}`,
      `--load-extension=${extension}`,
    ],
  });
  await context.addInitScript(() =>
    localStorage.setItem("remnexa-capture-paused", "1"),
  );
  let worker = context.serviceWorkers()[0];
  if (!worker) worker = await context.waitForEvent("serviceworker");
  const id = new URL(worker.url()).host;
  const alice = await login(context, "alice");
  const page = await context.newPage();
  await page.goto(origin);
  const popup = await context.newPage();
  await popup.goto(`chrome-extension://${id}/popup.html`);
  await popup.getByLabel("Approved local host").selectOption(origin);
  await popup.getByLabel("Enable task observations").check();
  await popup.getByRole("button", { name: "Apply capture settings" }).click();
  await expect.poll(async () => (await status(popup)).enabled).toBe(true);
  return {
    context,
    page,
    popup,
    alice,
    id,
    cleanup: async () => {
      await context.close();
      await rm(directory, { recursive: true, force: true });
    },
  };
}

test("S06 actual MV3 worker dies after server commit; retry preserves one original", async () => {
  const app = await setup();
  let release = () => {};
  try {
    const before = await timeline(app.context, app.alice);
    let committed = false,
      eventId = "";
    const held = new Promise<void>((resolve) => {
      release = resolve;
    });
    let handled = () => {};
    const completed = new Promise<void>((resolve) => {
      handled = resolve;
    });
    await app.context.route("**/api/extension/capture", async (route) => {
      const body = route.request().postDataJSON();
      eventId = body.batch.events[0].event_id;
      const result = await route.fetch();
      expect(result.status()).toBe(200);
      committed = true;
      await held;
      await route.abort();
      handled();
    });
    await app.page
      .getByRole("button", { name: /Prepare release notes/ })
      .click();
    await expect.poll(() => committed).toBe(true);
    expect(JSON.stringify(await queue(app.popup))).toContain(eventId);
    const cdp = await app.context.newCDPSession(app.page);
    const targets = await cdp.send("Target.getTargets");
    const target = targets.targetInfos.find(
      (t) =>
        t.type === "service_worker" &&
        t.url === `chrome-extension://${app.id}/worker.js`,
    );
    expect(target).toBeTruthy();
    await cdp.send("Target.closeTarget", { targetId: target!.targetId });
    release();
    await completed;
    await app.context.unroute("**/api/extension/capture");
    await app.popup
      .getByRole("button", { name: "Sync queued observations" })
      .click();
    await expect.poll(async () => (await status(app.popup)).pending).toBe(0);
    const after = await timeline(app.context, app.alice);
    expect(
      after.filter((e) => e.payload.event_id.endsWith(eventId)),
    ).toHaveLength(1);
    expect(after.length).toBeGreaterThan(before.length);
    await app.page.reload();
    expect(
      (await timeline(app.context, app.alice)).filter((e) =>
        e.payload.event_id.endsWith(eventId),
      ),
    ).toHaveLength(1);
  } finally {
    release();
    await app.cleanup();
  }
});

test("S06 privacy before queue, durable reload, logout isolation and explicit disable", async () => {
  const app = await setup();
  try {
    await app.context.route("**/api/extension/capture", (route) =>
      route.abort(),
    );
    await app.page.evaluate(() => {
      const privateArea = document.createElement("section");
      privateArea.dataset.brainPrivate = "true";
      privateArea.style.cssText =
        "position:fixed;top:0;right:0;z-index:9999;background:white;padding:12px";
      privateArea.innerHTML =
        '<button data-brain-action="task.open" data-brain-object="release-notes">Private control</button><input type="password" value="DO-NOT-CAPTURE-SECRET">';
      document.body.append(privateArea);
      history.pushState({}, "", "/?token=DO-NOT-CAPTURE-SECRET#private");
    });
    await app.page.getByRole("button", { name: "Private control" }).click();
    await app.page
      .getByRole("button", { name: /Prepare release notes/ })
      .click();
    await expect
      .poll(async () => (await status(app.popup)).pending)
      .toBeGreaterThan(0);
    const serialized = JSON.stringify(await queue(app.popup));
    expect(serialized).not.toContain("DO-NOT-CAPTURE-SECRET");
    expect(serialized).not.toContain("Private control");
    expect(serialized).not.toContain("csrf");
    expect(serialized).not.toContain("Bearer");
    const pending = (await status(app.popup)).pending;
    await app.page.reload();
    expect((await status(app.popup)).pending).toBeGreaterThanOrEqual(pending);
    const bob = await login(app.context, "bob");
    await app.page.reload();
    await app.popup
      .getByRole("button", { name: "Sync queued observations" })
      .click();
    await expect.poll(async () => (await status(app.popup)).pending).toBe(0);
    expect((await status(app.popup)).dropped).toBeGreaterThanOrEqual(pending);
    expect(await timeline(app.context, bob)).toEqual([]);
    await app.popup.getByLabel("Enable task observations").uncheck();
    await app.popup
      .getByRole("button", { name: "Apply capture settings" })
      .click();
    await app.page
      .getByRole("button", { name: /Prepare release notes/ })
      .click();
    expect((await status(app.popup)).pending).toBe(0);
    expect((await status(app.popup)).enabled).toBe(false);
  } finally {
    await app.cleanup();
  }
});

test("S06 actual extension enforces queue bounds, origin and current authority", async () => {
  const app = await setup();
  try {
    await app.context.route("**/api/extension/capture", (route) =>
      route.abort(),
    );
    await app.page
      .getByRole("button", { name: /Prepare release notes/ })
      .click();
    await expect.poll(async () => (await status(app.popup)).pending).toBe(1);
    // Seed the real queue at its limit, then use the actual worker enqueue path.
    await app.popup.evaluate(
      () =>
        new Promise<void>((resolve, reject) => {
          const request = indexedDB.open("remnexa-capture-v1", 1);
          request.onerror = () => reject(new Error("storage failed"));
          request.onsuccess = () => {
            const db = request.result,
              tx = db.transaction("streams", "readwrite");
            const store = tx.objectStore("streams"),
              read = store.getAll();
            read.onsuccess = () => {
              const state = read.result[0] as import("../sdk/queue").QueueState;
              const first = state.events[0]!;
              state.events = Array.from({ length: 500 }, (_, n) => ({
                ...first,
                event_id: crypto.randomUUID(),
                sequence: n + 1,
              }));
              state.sequence = 500;
              state.bytes = new TextEncoder().encode(
                JSON.stringify(state.events),
              ).length;
              store.put(state);
            };
            tx.oncomplete = () => {
              db.close();
              resolve();
            };
            tx.onerror = () => {
              db.close();
              reject(new Error("seed failed"));
            };
          };
        }),
    );
    await app.page
      .getByRole("button", { name: /Prepare release notes/ })
      .click();
    await expect.poll(async () => (await status(app.popup)).dropped).toBe(1);
    expect((await status(app.popup)).pending).toBe(500);
    expect(
      new TextEncoder().encode(JSON.stringify(await queue(app.popup))).length,
    ).toBeLessThan(1048576);
    const foreign = await app.context.newPage();
    await foreign.route("http://127.0.0.1:8826/**", (route) =>
      route.fulfill({
        contentType: "text/html",
        body: '<button data-brain-action="task.open" data-brain-object="release-notes">Other origin</button>',
      }),
    );
    await foreign.goto("http://127.0.0.1:8826/?token=OUTSIDE-SENTINEL");
    await foreign.getByRole("button", { name: "Other origin" }).click();
    expect((await status(app.popup)).dropped).toBe(1);
    expect(JSON.stringify(await queue(app.popup))).not.toContain(
      "OUTSIDE-SENTINEL",
    );
    await foreign.close();
    await app.context.unroute("**/api/extension/capture");
    // An HTTP authority failure must not retry pending data as another identity.
    await app.context.route("**/api/extension/capture", (route) =>
      route.fulfill({ status: 401, json: { detail: "Session expired" } }),
    );
    await app.popup
      .getByRole("button", { name: "Sync queued observations" })
      .click();
    await expect
      .poll(async () => (await status(app.popup)).enabled)
      .toBe(false);
    expect((await status(app.popup)).pending).toBe(0);
    expect((await status(app.popup)).dropped).toBe(501);
  } finally {
    await app.cleanup();
  }
});

test("S06 a mismatched receipt never acknowledges an observation", async () => {
  const app = await setup();
  try {
    await app.context.route("**/api/extension/capture", (route) =>
      route.fulfill({
        json: [{ event_id: "foreign-receipt", status: "accepted" }],
      }),
    );
    await app.page
      .getByRole("button", { name: /Prepare release notes/ })
      .click();
    await expect.poll(async () => (await status(app.popup)).pending).toBe(1);
    expect((await status(app.popup)).accepted).toBe(0);
    await app.context.unroute("**/api/extension/capture");
    await app.popup
      .getByRole("button", { name: "Sync queued observations" })
      .click();
    await expect.poll(async () => (await status(app.popup)).pending).toBe(0);
    expect((await status(app.popup)).accepted).toBe(1);
  } finally {
    await app.cleanup();
  }
});

test("S06 complete offline capture and identical settings preserve exact queued IDs", async () => {
  const app = await setup();
  try {
    await app.context.setOffline(true);
    await app.page
      .getByRole("button", { name: /Prepare release notes/ })
      .click();
    await expect.poll(async () => (await status(app.popup)).pending).toBe(1);
    const before = await queue(app.popup);
    await app.popup
      .getByRole("button", { name: "Apply capture settings" })
      .click();
    expect(await queue(app.popup)).toEqual(before);
    expect((await status(app.popup)).dropped).toBe(0);
    await app.context.setOffline(false);
    await app.popup
      .getByRole("button", { name: "Sync queued observations" })
      .click();
    await expect.poll(async () => (await status(app.popup)).pending).toBe(0);
    expect((await status(app.popup)).accepted).toBeGreaterThanOrEqual(1);
    const original = (before[0] as import("../sdk/queue").QueueState)
      .events[0]!;
    expect(
      (await timeline(app.context, app.alice)).filter((e) =>
        e.payload.event_id.endsWith(original.event_id),
      ),
    ).toHaveLength(1);
  } finally {
    await app.cleanup();
  }
});

test("S06 identity refresh bypasses delivery backoff and never reattributes old events", async () => {
  const app = await setup();
  try {
    await app.context.route("**/api/extension/capture", (route) =>
      route.abort(),
    );
    await app.page
      .getByRole("button", { name: /Prepare release notes/ })
      .click();
    await expect.poll(async () => (await status(app.popup)).pending).toBe(1);
    await app.popup.evaluate(async () => {
      const api = (
        globalThis as unknown as {
          chrome: {
            storage: {
              local: {
                get(
                  key: string,
                ): Promise<{ settings: Record<string, unknown> }>;
                set(value: unknown): Promise<void>;
              };
            };
          };
        }
      ).chrome;
      const { settings } = await api.storage.local.get("settings");
      await api.storage.local.set({
        settings: { ...settings, retry_at: Date.now() + 60000 },
      });
    });
    const bob = await login(app.context, "bob");
    await app.page.evaluate(() => {
      const channel = new BroadcastChannel("remnexa-session-v1");
      channel.postMessage("session changed");
      channel.close();
    });
    await expect.poll(async () => (await status(app.popup)).pending).toBe(0);
    expect((await status(app.popup)).dropped).toBe(1);
    await app.page
      .getByRole("button", { name: /Prepare release notes/ })
      .click();
    await expect.poll(async () => (await status(app.popup)).pending).toBe(1);
    const queued = (
      await queue(app.popup)
    )[0] as import("../sdk/queue").QueueState;
    expect(queued.epoch).toBe(bob.epoch);
    expect(queued.events[0]!.session_id).toBe(bob.epoch);
    await app.context.unroute("**/api/extension/capture");
    await app.popup
      .getByRole("button", { name: "Sync queued observations" })
      .click();
    await expect.poll(async () => (await status(app.popup)).pending).toBe(0);
    expect(
      (await timeline(app.context, bob)).filter((e) =>
        e.payload.event_id.endsWith(queued.events[0]!.event_id),
      ),
    ).toHaveLength(1);
  } finally {
    await app.cleanup();
  }
});
