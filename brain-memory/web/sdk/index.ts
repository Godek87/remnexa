import { DurableQueue, type QueueState, type UIEvent } from "./queue";
export type SubmittedMessage = {
  identifier: string;
  revision: number;
  sent_at: string;
  edited_at?: string | null;
  text: string;
};
export type MessageReceipt = {
  original: {
    identifier: string;
    recorded_at: string;
    actor: string;
    payload: {
      revision: number;
      text: string;
      author: string;
      conversation_id: string;
    };
    identity_basis: "source_reported";
  };
  evidence: {
    source: "remnexa-message";
    ref: string;
    revision: string;
    sha256: string;
  };
};
export type HostSession = {
  epoch: string;
  member: string;
  csrf: string;
  expires_at: string;
};
export type CaptureStatus = {
  mode: "active" | "paused" | "offline" | "signed_out" | "error";
  pending: number;
  dropped: number;
  excluded: number;
  accepted: number;
  bytes: number;
  reason: string | null;
  profile: "semantic-allowlist-v1";
};
type TrackType = UIEvent["event_type"];
type TrackData = UIEvent["data"];
const actions = new Set([
  "task.open",
  "task.save",
  "task.state",
  "task.form",
  "page.view",
  "capture.pause",
  "capture.resume",
]);
const types = new Set([
  "ui.page_viewed",
  "ui.element_activated",
  "ui.field_changed",
  "ui.form_submitted",
]);
const states = new Set(["open", "in_progress", "completed"]);
const safeId = /^[a-z][a-z0-9_-]{0,63}$/;
let singleton: Promise<BrainCapture> | null = null;
function parseSession(value: unknown): HostSession | null {
  if (value === null) return null;
  if (typeof value !== "object" || !value)
    throw new Error("Invalid host session");
  const s = value as Record<string, unknown>;
  if (
    typeof s.epoch !== "string" ||
    !/^[a-f0-9]{32}$/.test(s.epoch) ||
    typeof s.csrf !== "string" ||
    !/^[a-f0-9]{64}$/.test(s.csrf) ||
    typeof s.member !== "string" ||
    !safeId.test(s.member) ||
    typeof s.expires_at !== "string" ||
    !Number.isFinite(Date.parse(s.expires_at))
  )
    throw new Error("Invalid host session");
  return {
    epoch: s.epoch,
    csrf: s.csrf,
    member: s.member,
    expires_at: s.expires_at,
  };
}
export class BrainCapture {
  private session: HostSession | null = null;
  private object: string | null = null;
  private paused = localStorage.getItem("remnexa-capture-paused") === "1";
  private stopped = false;
  private identifying = false;
  private failures = 0;
  private timer: ReturnType<typeof setTimeout> | null = null;
  private controller = new AbortController();
  private listeners = new Set<(status: CaptureStatus) => void>();
  private sessionListeners = new Set<(session: HostSession | null) => void>();
  private channel = new BroadcastChannel("remnexa-session-v1");
  private historyCleanup: (() => void) | null = null;
  private status: CaptureStatus = {
    mode: "signed_out",
    pending: 0,
    dropped: 0,
    excluded: 0,
    accepted: 0,
    bytes: 0,
    reason: null,
    profile: "semantic-allowlist-v1",
  };
  private constructor(
    private queue: DurableQueue,
    private captureMessages: boolean,
  ) {}
  static initialize(
    options: {
      maxEvents?: number;
      maxBytes?: number;
      captureMessages?: boolean;
    } = {},
  ): Promise<BrainCapture> {
    if (singleton) return singleton;
    singleton = (async () => {
      if (!navigator.locks || !indexedDB || !crypto.randomUUID)
        throw new Error("This browser cannot provide durable capture");
      const sdk = new BrainCapture(
        await DurableQueue.open(options.maxEvents, options.maxBytes),
        options.captureMessages === true,
      );
      try {
        await sdk.identify();
        sdk.install();
        return sdk;
      } catch (error) {
        sdk.dispose();
        throw error;
      }
    })();
    singleton.catch(() => {
      singleton = null;
    });
    return singleton;
  }
  onStatus(listener: (status: CaptureStatus) => void): () => void {
    this.listeners.add(listener);
    listener({ ...this.status });
    return () => this.listeners.delete(listener);
  }
  onSession(listener: (session: HostSession | null) => void): () => void {
    this.sessionListeners.add(listener);
    listener(this.session ? { ...this.session } : null);
    return () => this.sessionListeners.delete(listener);
  }
  private notify(update: Partial<CaptureStatus>): void {
    this.status = { ...this.status, ...update };
    this.listeners.forEach((listener) => listener({ ...this.status }));
  }
  private received(state: QueueState): void {
    this.notify({
      pending: state.events.length,
      bytes: state.bytes,
      dropped: state.dropped,
      excluded: state.excluded,
      accepted: state.accepted,
    });
  }
  async identify(): Promise<HostSession | null> {
    // Serialize session replacement with queue appends across all tabs.
    return navigator.locks.request("remnexa-capture-session", async () => {
      this.identifying = true;
      try {
        const response = await fetch("/api/bootstrap", {
          credentials: "same-origin",
          cache: "no-store",
          signal: AbortSignal.timeout(10000),
        });
        if (!response.ok) throw new Error("Host session unavailable");
        const body = (await response.json()) as { session?: unknown };
        const next = parseSession(body.session);
        const changed = this.session?.epoch !== next?.epoch;
        const discarded = await this.queue.clearOtherSessions(
          next?.epoch ?? "",
        );
        this.session = next;
        if (changed) {
          this.object = null;
          this.notify({
            pending: 0,
            accepted: 0,
            bytes: 0,
            dropped: discarded,
            excluded: 0,
            reason: discarded
              ? `${discarded} pending observations discarded after session change`
              : null,
          });
          this.sessionListeners.forEach((listener) =>
            listener(next ? { ...next } : null),
          );
        }
        this.notify({
          mode: next ? (this.paused ? "paused" : "active") : "signed_out",
        });
        if (next) {
          this.received(
            await this.queue.mutate(next.epoch, (state) => {
              state.dropped += discarded;
            }),
          );
          this.schedule(500);
        }
        return next;
      } catch (error) {
        this.notify({
          mode: "error",
          reason:
            "Host session could not be verified. Capture is paused until re-identification.",
        });
        this.paused = true;
        throw error;
      } finally {
        this.identifying = false;
      }
    });
  }
  async captureMessage(input: SubmittedMessage): Promise<MessageReceipt> {
    const current = this.session;
    if (
      !this.captureMessages ||
      !current ||
      this.stopped ||
      this.paused ||
      this.identifying
    )
      throw new Error(
        "Explicit message capture is disabled or the host session is unavailable.",
      );
    if (
      !/^[a-zA-Z0-9_-]{1,64}$/.test(input.identifier) ||
      !Number.isInteger(input.revision) ||
      input.revision < 1 ||
      input.revision > 2147483647 ||
      !input.text ||
      [...input.text].length > 12000 ||
      new TextEncoder().encode(input.text).length > 32768 ||
      input.text.includes("\u0000") ||
      !Number.isFinite(Date.parse(input.sent_at))
    )
      throw new Error("Message is outside the explicit content limits.");
    // Reconstruct the allowlisted submitted fields. No DOM, identities or secrets are read.
    const response = await fetch(`/api/messages/${input.identifier}`, {
      method: "PUT",
      credentials: "same-origin",
      cache: "no-store",
      headers: {
        "Content-Type": "application/json",
        "X-CSRF-Token": current.csrf,
      },
      body: JSON.stringify({
        epoch: current.epoch,
        revision: input.revision,
        sent_at: input.sent_at,
        edited_at: input.edited_at ?? null,
        text: input.text,
      }),
      signal: AbortSignal.timeout(10000),
    });
    if (!response.ok)
      throw new Error(
        `Message not confirmed (${response.status}). Retry the same identifier and revision.`,
      );
    const result = (await response.json()) as MessageReceipt;
    const confirmed = await this.identify();
    if (confirmed?.epoch !== current.epoch)
      throw new Error("Session changed; previous message response discarded.");
    if (
      result.original?.payload?.revision !== input.revision ||
      result.original.payload.text !== input.text ||
      result.evidence?.source !== "remnexa-message" ||
      result.evidence.ref !== result.original.identifier ||
      result.evidence.revision !== String(input.revision) ||
      !/^[a-f0-9]{64}$/.test(result.evidence.sha256)
    )
      throw new Error("Message receipt could not be verified.");
    return result;
  }
  attachObject(identifier: string): void {
    if (!safeId.test(identifier)) throw new Error("Invalid capture object");
    this.object = identifier;
  }
  async track(
    type: TrackType,
    data: TrackData,
    operation?: string,
  ): Promise<void> {
    const current = this.session;
    if (!current || this.stopped || this.paused || this.identifying) return;
    const allowed =
      this.object &&
      types.has(type) &&
      actions.has(data.label) &&
      (data.route === undefined ||
        ["/", "/tasks", "/memory"].includes(data.route)) &&
      (data.field === undefined || data.field === "state") &&
      (data.before === undefined || states.has(data.before)) &&
      (data.after === undefined || states.has(data.after)) &&
      (operation === undefined || /^[a-zA-Z0-9_-]{1,128}$/.test(operation));
    try {
      if (!allowed) {
        this.received(
          await this.queue.mutate(current.epoch, (state) => {
            state.excluded += 1;
          }),
        );
        return;
      }
      // Reconstruct before persistence: no DOM, credentials, arbitrary text or input spread.
      const filtered: TrackData = { label: data.label };
      if (data.route !== undefined) filtered.route = data.route;
      if (data.field !== undefined) filtered.field = data.field;
      if (data.before !== undefined) filtered.before = data.before;
      if (data.after !== undefined) filtered.after = data.after;
      const draft = {
        event_id: crypto.randomUUID(),
        event_type: type,
        occurred_at: new Date().toISOString(),
        objects: [{ kind: "task" as const, identifier: this.object! }],
        data: filtered,
        ...(operation
          ? { operation_id: operation, correlation_id: operation }
          : {}),
      };
      await navigator.locks.request("remnexa-capture-session", async () => {
        if (this.session?.epoch === current.epoch)
          this.received(await this.queue.append(current.epoch, draft));
      });
      this.schedule(500);
    } catch {
      this.notify({
        mode: "error",
        dropped: this.status.dropped + 1,
        reason:
          "Browser storage failed; this observation was not durably queued",
      });
    }
  }
  private schedule(delay: number): void {
    if (this.timer || this.stopped || this.paused || !this.session) return;
    this.timer = setTimeout(() => {
      this.timer = null;
      void this.flush();
    }, delay);
  }
  private retry(): void {
    this.failures += 1;
    this.notify({
      mode: "offline",
      reason: "Delivery unavailable. The bounded local queue is retained.",
    });
    this.schedule(
      Math.min(30000, 1000 * 2 ** Math.min(this.failures, 5)) +
        Math.random() * 300,
    );
  }
  async flush(): Promise<void> {
    if (!this.session || this.paused || this.stopped || this.identifying)
      return;
    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    try {
      await navigator.locks.request(
        "remnexa-capture-flush",
        { ifAvailable: true },
        async (lock) => {
          if (!lock) {
            this.schedule(1000);
            return;
          }
          const current = this.session;
          if (!current) return;
          const state = await this.queue.snapshot(current.epoch);
          this.received(state);
          if (!state.events.length) return;
          const batch = state.events.slice(0, 20);
          const response = await fetch("/api/capture", {
            method: "POST",
            credentials: "same-origin",
            headers: {
              "Content-Type": "application/json",
              "X-CSRF-Token": current.csrf,
            },
            body: JSON.stringify({
              epoch: current.epoch,
              batch: { events: batch },
            }),
            signal: AbortSignal.timeout(10000),
          });
          if (response.status === 401 || response.status === 403) {
            this.paused = true;
            this.notify({
              mode: "paused",
              reason:
                "Capture authority expired or changed. Re-identify before resuming.",
            });
            return;
          }
          if (!response.ok) throw new Error("Capture request failed");
          const receipts: unknown = await response.json();
          if (!Array.isArray(receipts) || receipts.length !== batch.length)
            throw new Error("Invalid receipt set");
          const prefix = current.epoch + "-";
          const sent = new Set(batch.map((event) => event.event_id));
          const accepted = new Set<string>(),
            rejected = new Set<string>(),
            seen = new Set<string>();
          for (const receipt of receipts) {
            if (
              !receipt ||
              typeof receipt !== "object" ||
              typeof receipt.event_id !== "string" ||
              !receipt.event_id.startsWith(prefix)
            )
              throw new Error("Invalid receipt identity");
            const id = receipt.event_id.slice(prefix.length);
            if (!sent.has(id) || seen.has(id))
              throw new Error("Receipt does not match batch");
            seen.add(id);
            if (receipt.status === "accepted" || receipt.status === "duplicate")
              accepted.add(id);
            else if (receipt.status === "rejected") rejected.add(id);
            else if (receipt.status !== "retryable")
              throw new Error("Invalid receipt status");
          }
          // Session cleanup wins over any response for the previous identity.
          await navigator.locks.request("remnexa-capture-session", async () => {
            if (this.session?.epoch === current.epoch)
              this.received(
                await this.queue.acknowledge(current.epoch, accepted, rejected),
              );
          });
          if (accepted.size + rejected.size < batch.length) {
            this.retry();
            return;
          }
          this.failures = 0;
          this.notify({
            mode: this.session
              ? this.paused
                ? "paused"
                : "active"
              : "signed_out",
            reason: rejected.size
              ? `${rejected.size} observations rejected by capture policy`
              : null,
          });
          if (this.status.pending) this.schedule(500);
        },
      );
    } catch {
      this.retry();
    }
  }
  pause(): void {
    this.paused = true;
    this.notify({ mode: "paused" });
    try {
      localStorage.setItem("remnexa-capture-paused", "1");
    } catch {
      this.notify({
        reason:
          "Paused in this tab only; browser settings storage is unavailable.",
      });
    }
  }
  async resume(): Promise<void> {
    await this.identify();
    localStorage.removeItem("remnexa-capture-paused");
    this.paused = false;
    this.notify({ mode: this.session ? "active" : "signed_out" });
    await this.flush();
  }
  async sessionChanged(): Promise<void> {
    await this.identify();
    this.channel.postMessage("session-changed");
  }
  private install(): void {
    const signal = this.controller.signal;
    document.addEventListener(
      "click",
      (event) => {
        const target =
          event.target instanceof Element
            ? event.target.closest<HTMLElement>("[data-brain-action]")
            : null;
        if (
          !target ||
          target instanceof HTMLFormElement ||
          target.closest("[data-brain-private]")
        )
          return;
        const object = target.dataset.brainObject;
        if (object && safeId.test(object)) this.attachObject(object);
        void this.track("ui.element_activated", {
          label: target.dataset.brainAction ?? "",
        });
      },
      { signal, passive: true },
    );
    document.addEventListener(
      "submit",
      (event) => {
        const form = event.target;
        if (
          !(form instanceof HTMLFormElement) ||
          form.closest("[data-brain-private]") ||
          !form.dataset.brainAction
        )
          return;
        void this.track("ui.form_submitted", {
          label: form.dataset.brainAction,
        });
      },
      { signal },
    );
    document.addEventListener(
      "change",
      (event) => {
        const field = event.target;
        if (
          !(field instanceof HTMLSelectElement) ||
          field.closest("[data-brain-private]") ||
          field.dataset.brainField !== "state"
        )
          return;
        void this.track("ui.field_changed", {
          label: "task.state",
          field: "state",
          after: field.value,
        });
      },
      { signal, passive: true },
    );
    const navigation = () =>
      void this.track("ui.page_viewed", {
        label: "page.view",
        route: location.pathname,
      });
    const push = history.pushState,
      replace = history.replaceState;
    const pushWrapper: History["pushState"] = function (
      this: History,
      ...args
    ) {
      push.apply(this, args);
      navigation();
    };
    const replaceWrapper: History["replaceState"] = function (
      this: History,
      ...args
    ) {
      replace.apply(this, args);
      navigation();
    };
    history.pushState = pushWrapper;
    history.replaceState = replaceWrapper;
    this.historyCleanup = () => {
      if (history.pushState === pushWrapper) history.pushState = push;
      if (history.replaceState === replaceWrapper)
        history.replaceState = replace;
    };
    const reidentify = () => {
      void this.identify()
        .then(() => this.flush())
        .catch(() => {});
    };
    window.addEventListener(
      "storage",
      (event) => {
        if (event.key !== "remnexa-capture-paused") return;
        this.paused = event.newValue === "1";
        this.notify({
          mode: this.session
            ? this.paused
              ? "paused"
              : "active"
            : "signed_out",
        });
        if (!this.paused) reidentify();
      },
      { signal },
    );
    window.addEventListener("online", () => void this.flush(), { signal });
    window.addEventListener("popstate", navigation, { signal });
    document.addEventListener(
      "visibilitychange",
      () => {
        if (!document.hidden) reidentify();
      },
      { signal },
    );
    window.addEventListener("pageshow", reidentify, { signal });
    // No unload delivery promise: completed IndexedDB transactions survive page closure.
    this.channel.onmessage = reidentify;
  }
  dispose(): void {
    this.stopped = true;
    this.controller.abort();
    this.channel.close();
    this.historyCleanup?.();
    if (this.timer) clearTimeout(this.timer);
    this.queue.close();
    this.listeners.clear();
    this.sessionListeners.clear();
    singleton = null;
  }
}
