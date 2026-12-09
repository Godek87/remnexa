import { DurableQueue, type UIEvent } from "../sdk/queue";
import { draft, epochOf, object, originOf, origins } from "./protocol";

type Meta = {
  enabled: boolean;
  origin: string;
  epoch: string | null;
  expires_at: number;
  discarded: number;
  retry_at: number;
  failures: number;
  problem: string | null;
};
const initial: Meta = {
  enabled: false,
  origin: origins[1]!,
  epoch: null,
  expires_at: 0,
  discarded: 0,
  retry_at: 0,
  failures: 0,
  problem: null,
};
async function read(): Promise<Meta> {
  const raw = object((await chrome.storage.local.get("settings")).settings);
  const count = (v: unknown) =>
    typeof v === "number" && Number.isSafeInteger(v) && v >= 0 ? v : 0;
  return {
    enabled: raw.enabled === true,
    origin: originOf(raw.origin) ?? initial.origin,
    epoch: epochOf(raw.epoch),
    expires_at: count(raw.expires_at),
    discarded: count(raw.discarded),
    retry_at: count(raw.retry_at),
    failures: count(raw.failures),
    problem: typeof raw.problem === "string" ? raw.problem.slice(0, 120) : null,
  };
}
async function write(meta: Meta): Promise<void> {
  await chrome.storage.local.set({ settings: meta });
}
async function snapshot(meta: Meta, queue: DurableQueue): Promise<unknown> {
  const state = meta.epoch ? await queue.snapshot(meta.epoch) : null;
  return {
    ...meta,
    pending: state?.events.length ?? 0,
    accepted: state?.accepted ?? 0,
    dropped: (state?.dropped ?? 0) + meta.discarded,
    bytes: state?.bytes ?? 0,
    coverage: "marked-task-observations-only",
  };
}
async function discard(
  meta: Meta,
  queue: DurableQueue,
  keep = "",
): Promise<void> {
  if (meta.epoch && meta.epoch !== keep)
    meta.discarded += (await queue.snapshot(meta.epoch)).dropped;
  meta.discarded += await queue.clearOtherSessions(keep);
}
async function session(
  tab: number,
  meta: Meta,
  queue: DurableQueue,
): Promise<string | null> {
  const reply = object(await chrome.tabs.sendMessage(tab, { type: "session" }));
  if (!("epoch" in reply)) throw new Error("Host session unavailable");
  const next = epochOf(reply.epoch);
  const expiry = typeof reply.expires_at === "number" ? reply.expires_at : 0;
  if (next && (!Number.isSafeInteger(expiry) || expiry <= Date.now()))
    throw new Error("Invalid session expiry");
  if (next !== meta.epoch) {
    await discard(meta, queue, next ?? "");
    meta.epoch = next;
    meta.retry_at = 0;
    meta.failures = 0;
    meta.problem = next ? null : "Sign in to the approved host.";
  }
  meta.expires_at = next ? expiry : 0;
  await write(meta);
  return next;
}
function receipts(
  value: unknown,
  events: UIEvent[],
  epoch: string,
): { accepted: Set<string>; rejected: Set<string> } {
  if (!Array.isArray(value) || value.length !== events.length)
    throw new Error("Invalid receipts");
  const expected = new Set(events.map((e) => epoch + "-" + e.event_id));
  const seen = new Set<string>(),
    accepted = new Set<string>(),
    rejected = new Set<string>();
  for (const raw of value) {
    const r = object(raw);
    if (
      typeof r.event_id !== "string" ||
      !expected.has(r.event_id) ||
      seen.has(r.event_id)
    )
      throw new Error("Invalid receipts");
    seen.add(r.event_id);
    const id = r.event_id.slice(epoch.length + 1);
    if (r.status === "accepted" || r.status === "duplicate") accepted.add(id);
    else if (r.status === "rejected") rejected.add(id);
    else if (r.status !== "retryable") throw new Error("Invalid receipts");
  }
  return { accepted, rejected };
}

async function flush(
  tab: number,
  meta: Meta,
  queue: DurableQueue,
): Promise<void> {
  if (!meta.epoch || !meta.enabled || meta.retry_at > Date.now()) return;
  const epoch = meta.epoch;
  const events = (await queue.snapshot(epoch)).events.slice(0, 20);
  if (!events.length) return;
  const response = object(
    await chrome.tabs.sendMessage(tab, { type: "deliver", epoch, events }),
  );
  if (response.code === 401 || response.code === 403) {
    await discard(meta, queue);
    meta.epoch = null;
    meta.expires_at = 0;
    meta.enabled = false;
    meta.problem =
      "Authority expired or revoked. Sign in, then explicitly enable capture.";
    await write(meta);
    return;
  }
  if (response.code !== 200) throw new Error("Delivery unavailable");
  const ack = receipts(response.receipts, events, epoch);
  await queue.acknowledge(epoch, ack.accepted, ack.rejected);
  if (ack.accepted.size + ack.rejected.size < events.length)
    throw new Error("Retry pending");
  meta.failures = 0;
  meta.retry_at = 0;
  meta.problem = null;
  await write(meta);
}

async function execute(
  message: unknown,
  sender: {
    id?: string;
    url?: string;
    frameId?: number;
    tab?: { id?: number; url?: string };
  },
): Promise<unknown> {
  if (sender.id !== chrome.runtime.id) return { error: "Sender denied" };
  const msg = object(message);
  const popup =
    sender.url === `chrome-extension://${chrome.runtime.id}/popup.html`;
  const contentOrigin = sender.frameId === 0 ? originOf(sender.url) : null;
  if (!popup && !contentOrigin && msg.type !== "alarm")
    return { error: "Surface denied" };
  return navigator.locks.request("remnexa-extension-v1", async () => {
    const queue = await DurableQueue.open();
    const meta = await read();
    try {
      if (
        msg.type === "configure" &&
        popup &&
        typeof msg.enabled === "boolean" &&
        origins.includes(String(msg.origin))
      ) {
        if (meta.origin !== msg.origin || meta.enabled !== msg.enabled) {
          await discard(meta, queue);
          meta.origin = String(msg.origin);
          meta.enabled = msg.enabled;
          meta.epoch = null;
          meta.expires_at = 0;
          meta.retry_at = 0;
          meta.failures = 0;
          meta.problem = null;
          await write(meta);
        }
      } else if (msg.type === "status" && popup)
        return await snapshot(meta, queue);
      if (!meta.enabled) return await snapshot(meta, queue);
      if (!popup && msg.type !== "alarm" && contentOrigin !== meta.origin)
        return { error: "Origin denied" };
      // A network call cannot precede durable capture. The cached epoch and
      // expiry only authorize local queueing; delivery always rechecks the host.
      if (msg.type === "observe") {
        const clean = draft(msg.draft);
        if (
          !clean ||
          !meta.epoch ||
          msg.epoch !== meta.epoch ||
          meta.expires_at <= Date.now()
        )
          return {
            error: "Observation excluded: current host session required",
          };
        await queue.append(meta.epoch, clean);
      }
      if (msg.type === "sync" && popup) meta.retry_at = 0;
      if (msg.type === "observe" && meta.retry_at > Date.now())
        return await snapshot(meta, queue);
      const candidates = await chrome.tabs.query({ url: "http://127.0.0.1/*" });
      const tab =
        contentOrigin === meta.origin
          ? sender.tab?.id
          : candidates.find((t) => originOf(t.url) === meta.origin)?.id;
      if (tab === undefined) {
        meta.problem = "Open the approved host to deliver queued observations.";
        await write(meta);
        return await snapshot(meta, queue);
      }
      const current = await session(tab, meta, queue);
      if (current) await flush(tab, meta, queue);
      return await snapshot(meta, queue);
    } catch {
      meta.failures = Math.min(meta.failures + 1, 30);
      meta.retry_at =
        Date.now() +
        Math.min(30000, 1000 * 2 ** Math.min(meta.failures, 5)) +
        Math.floor(Math.random() * 300);
      meta.problem =
        "Delivery or storage unavailable. Check the host; pending observations are not acknowledged.";
      await write(meta);
      return { error: meta.problem };
    } finally {
      queue.close();
    }
  });
}

chrome.runtime.onMessage.addListener((message, sender, respond) => {
  void execute(message, sender).then(respond, () =>
    respond({ error: "Extension storage unavailable" }),
  );
  return true;
});
void chrome.alarms.create("memory-retry", { periodInMinutes: 0.5 });
chrome.alarms.onAlarm.addListener((alarm) => {
  if (alarm.name === "memory-retry")
    void execute({ type: "alarm" }, { id: chrome.runtime.id }).catch(() => {});
});
chrome.webNavigation.onHistoryStateUpdated.addListener((detail) => {
  if (detail.frameId === 0 && originOf(detail.url))
    void chrome.tabs
      .sendMessage(detail.tabId, { type: "route" })
      .catch(() => {});
});
