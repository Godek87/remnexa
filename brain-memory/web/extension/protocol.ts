import type { UIEvent } from "../sdk/queue";

export const origins = [
  "http://127.0.0.1:8823",
  "http://127.0.0.1:8824",
  "http://127.0.0.1:8825",
];
export const paths = new Set(["/", "/tasks", "/memory"]);
const actions = new Set([
  "task.open",
  "task.save",
  "task.state",
  "task.form",
  "page.view",
]);
const types = new Set([
  "ui.page_viewed",
  "ui.element_activated",
  "ui.field_changed",
  "ui.form_submitted",
]);
const tasks = new Set(["release-notes", "onboarding", "quality-check"]);
export const states = new Set(["open", "in_progress", "completed"]);
export type Draft = Omit<UIEvent, "sequence" | "stream_id" | "session_id">;

export function object(value: unknown): Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {};
}
export function originOf(value: unknown): string | null {
  if (typeof value !== "string") return null;
  try {
    const origin = new URL(value).origin;
    return origins.includes(origin) ? origin : null;
  } catch {
    return null;
  }
}
export function epochOf(value: unknown): string | null {
  return typeof value === "string" && /^[a-f0-9]{32}$/.test(value)
    ? value
    : null;
}

/** Construct only approved data before extension IPC AND again before persistence. */
export function draft(value: unknown): Draft | null {
  const v = object(value),
    data = object(v.data);
  if (
    typeof v.event_type !== "string" ||
    !types.has(v.event_type) ||
    typeof v.event_id !== "string" ||
    !/^[a-f0-9-]{36}$/.test(v.event_id) ||
    typeof v.occurred_at !== "string" ||
    v.occurred_at.length > 40 ||
    !Number.isFinite(Date.parse(v.occurred_at)) ||
    typeof data.label !== "string" ||
    !actions.has(data.label)
  )
    return null;
  const clean: UIEvent["data"] = { label: data.label };
  if (data.route !== undefined) {
    if (typeof data.route !== "string" || !paths.has(data.route)) return null;
    clean.route = data.route;
  }
  if (data.field !== undefined) {
    if (data.field !== "state") return null;
    clean.field = "state";
  }
  for (const key of ["before", "after"] as const) {
    if (data[key] !== undefined) {
      if (typeof data[key] !== "string" || !states.has(data[key])) return null;
      clean[key] = data[key];
    }
  }
  if (!Array.isArray(v.objects) || v.objects.length !== 1) return null;
  const objects: UIEvent["objects"] = [];
  for (const raw of v.objects) {
    const ref = object(raw);
    if (
      ref.kind !== "task" ||
      typeof ref.identifier !== "string" ||
      !tasks.has(ref.identifier)
    )
      return null;
    objects.push({ kind: "task", identifier: ref.identifier });
  }
  return {
    event_id: v.event_id,
    event_type: v.event_type as UIEvent["event_type"],
    occurred_at: v.occurred_at,
    data: clean,
    objects,
  };
}
