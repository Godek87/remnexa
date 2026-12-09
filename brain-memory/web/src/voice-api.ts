import type { HostSession } from "../sdk";

export type Evidence = {
  source: string;
  ref: string;
  revision: string;
  sha256: string;
};
export type Segment = { start_ms: number; end_ms: number; text: string };
export type Original = {
  state: "uploading" | "ready";
  received: number[];
  evidence: Evidence | null;
  manifest: { size: number; sha256: string; media_type: string };
};
export type Job = {
  status: "queued" | "processing" | "completed" | "failed" | "unavailable";
  attempts: number;
  revision: number | null;
  error: string | null;
};
export type Transcript = {
  revision: number;
  origin: string;
  result: {
    segments: Segment[];
    language: string;
    processor: { model_name: string; model_revision: string };
    metadata: { duration_ms: number };
  };
};
export type TranscriptResponse = { transcript: Transcript; evidence: Evidence };
export type Hit = {
  local_id: string;
  hit: {
    transcript: Evidence;
    audio: Evidence;
    segment: Segment;
    segment_index: number;
    match: string;
  };
};
export type VoicePointer = { id: string; revision: number };
export type PreparedAudio = {
  id: string;
  file: Blob;
  manifest: {
    media_type: string;
    language: "en" | "ru";
    size: number;
    sha256: string;
    captured_at: string;
  };
};
export const MAX_AUDIO = 32 * 1024 * 1024;

export async function sha256(data: ArrayBuffer): Promise<string> {
  return Array.from(
    new Uint8Array(await crypto.subtle.digest("SHA-256", data)),
    (b) => b.toString(16).padStart(2, "0"),
  ).join("");
}

export class VoiceApi {
  private controller = new AbortController();
  constructor(readonly session: HostSession) {}
  close() {
    this.controller.abort();
  }
  get closed() {
    return this.controller.signal.aborted;
  }
  path(id: string) {
    return `/api/voice/${encodeURIComponent(id)}`;
  }
  audio(id: string) {
    return `${this.path(id)}/audio?epoch=${this.session.epoch}`;
  }
  async request<T>(path: string, method = "GET", body?: unknown): Promise<T> {
    const response = await fetch(path, {
      method,
      credentials: "same-origin",
      signal: this.controller.signal,
      headers: {
        "Content-Type": "application/json",
        "X-CSRF-Token": this.session.csrf,
        "X-Host-Epoch": this.session.epoch,
      },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    if (!response.ok)
      throw new Error(
        response.status === 409
          ? "The original or revision changed. Refresh before retrying."
          : response.status === 401 || response.status === 403
            ? "Voice access is unavailable. Check your current session and permissions."
            : `Voice request failed (${response.status}). No completion has been confirmed; retry the same request.`,
      );
    const result = (await response.json()) as T;
    const bootstrap = await fetch("/api/bootstrap", {
      signal: this.controller.signal,
      credentials: "same-origin",
    });
    if (
      !bootstrap.ok ||
      (await bootstrap.json()).session?.epoch !== this.session.epoch ||
      this.closed
    )
      throw new Error("Session changed. Previous voice response discarded.");
    return result;
  }
  async upload(
    draft: PreparedAudio,
    progress: (value: string) => void,
  ): Promise<Original> {
    const path = this.path(draft.id);
    const receipt = await this.request<Original>(path, "PUT", draft.manifest);
    for (
      let start = 0, index = 0;
      start < draft.file.size;
      start += 65536, index++
    ) {
      if (!receipt.received.includes(index)) {
        const data = await draft.file.slice(start, start + 65536).arrayBuffer();
        let binary = "";
        for (const byte of new Uint8Array(data))
          binary += String.fromCharCode(byte);
        await this.request(`${path}/chunks/${index}`, "PUT", {
          data_base64: btoa(binary),
          sha256: await sha256(data),
        });
      }
      progress(
        `Saving original · ${Math.min(100, Math.round(((start + 65536) / draft.file.size) * 100))}%`,
      );
    }
    return this.request<Original>(`${path}/finalize`, "POST");
  }
}
