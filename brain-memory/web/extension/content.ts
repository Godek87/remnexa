import { draft, epochOf, object, originOf, paths, states } from "./protocol";
import type { UIEvent } from "../sdk/queue";

let epoch: string | null = null;
let selected: string | null = null;
let expiresAt = 0;

async function session(): Promise<{
  epoch: string;
  csrf: string;
  expires_at: number;
} | null> {
  const response = await fetch("/api/bootstrap", {
    credentials: "same-origin",
    cache: "no-store",
    signal: AbortSignal.timeout(10000),
  });
  if (!response.ok) throw new Error("Host unavailable");
  const current = object(object(await response.json()).session);
  epoch = epochOf(current.epoch);
  expiresAt =
    typeof current.expires_at === "string" ? Date.parse(current.expires_at) : 0;
  if (
    !epoch ||
    typeof current.csrf !== "string" ||
    !/^[a-f0-9]{64}$/.test(current.csrf) ||
    typeof current.expires_at !== "string" ||
    !Number.isSafeInteger(expiresAt) ||
    expiresAt <= Date.now()
  ) {
    epoch = null;
    selected = null;
    return null;
  }
  return { epoch, csrf: current.csrf, expires_at: expiresAt };
}

async function bridge(message: unknown): Promise<unknown> {
  const msg = object(message);
  if (msg.type === "session") {
    const current = await session();
    return {
      epoch: current?.epoch ?? null,
      expires_at: current?.expires_at ?? 0,
    };
  }
  if (msg.type === "route") {
    observe("ui.page_viewed", { label: "page.view", route: location.pathname });
    return { ok: true };
  }
  if (
    msg.type !== "deliver" ||
    !Array.isArray(msg.events) ||
    msg.events.length > 20
  )
    return { code: 400 };
  const current = await session();
  if (!current || current.epoch !== msg.epoch) return { code: 403 };
  const response = await fetch("/api/extension/capture", {
    method: "POST",
    credentials: "same-origin",
    signal: AbortSignal.timeout(10000),
    headers: {
      "Content-Type": "application/json",
      "X-CSRF-Token": current.csrf,
    },
    body: JSON.stringify({
      epoch: current.epoch,
      batch: { events: msg.events },
    }),
  });
  if (!response.ok) return { code: response.status };
  return { code: 200, receipts: await response.json() };
}

function observe(
  type: UIEvent["event_type"],
  data: UIEvent["data"],
  target: string | null = selected,
): void {
  if (!epoch || expiresAt <= Date.now()) return;
  const clean = draft({
    event_id: crypto.randomUUID(),
    event_type: type,
    occurred_at: new Date().toISOString(),
    data,
    objects: target ? [{ kind: "task", identifier: target }] : [],
  });
  if (clean)
    void chrome.runtime
      .sendMessage({ type: "observe", epoch, draft: clean })
      .catch(() => {
        epoch = null;
      });
}

function privateElement(event: Event): Element | null {
  const el = event.target;
  if (
    !(el instanceof Element) ||
    !event.isTrusted ||
    el.closest(
      '[data-brain-private],input[type="password"],textarea,[contenteditable="true"]',
    )
  )
    return null;
  return el;
}
async function hello(): Promise<void> {
  try {
    await chrome.runtime.sendMessage({ type: "hello" });
  } catch {
    epoch = null;
  }
}

if (window.top === window && originOf(location.href)) {
  chrome.runtime.onMessage.addListener((message, sender, respond) => {
    if (sender.id !== chrome.runtime.id) return false;
    void bridge(message).then(respond, () => respond({ code: 503 }));
    return true;
  });
  document.addEventListener(
    "click",
    (event) => {
      const el = privateElement(event)?.closest<HTMLElement>(
        "[data-brain-action]",
      );
      if (!el) return;
      if (el.dataset.brainObject) selected = el.dataset.brainObject;
      observe("ui.element_activated", { label: el.dataset.brainAction ?? "" });
    },
    true,
  );
  document.addEventListener(
    "change",
    (event) => {
      const el = privateElement(event);
      if (
        el instanceof HTMLSelectElement &&
        el.dataset.brainField === "state" &&
        states.has(el.value)
      )
        observe("ui.field_changed", {
          label: "task.state",
          field: "state",
          after: el.value,
        });
    },
    true,
  );
  document.addEventListener(
    "submit",
    (event) => {
      const el = privateElement(event)?.closest<HTMLElement>(
        "form[data-brain-action]",
      );
      if (el)
        observe("ui.form_submitted", { label: el.dataset.brainAction ?? "" });
    },
    true,
  );
  window.addEventListener("popstate", () => {
    if (paths.has(location.pathname))
      observe("ui.page_viewed", {
        label: "page.view",
        route: location.pathname,
      });
  });
  window.addEventListener("online", () => {
    void hello();
  });
  window.addEventListener("focus", () => {
    void hello();
  });
  const changes = new BroadcastChannel("remnexa-session-v1");
  changes.onmessage = () => {
    epoch = null;
    selected = null;
    void hello();
  };
  void hello();
}
