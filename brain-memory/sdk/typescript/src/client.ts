/** Remnexa client over the REST /v1 API. Zero runtime dependencies (global fetch). */

import { APIConnectionError, RemnexaError, errorFor } from "./errors.ts";
import { VERSION } from "./version.ts";

export const DEFAULT_BASE_URL = "http://127.0.0.1:8811";
export const DEFAULT_TIMEOUT_MS = 30_000;
export const DEFAULT_MAX_RETRIES = 3;
const RETRY_STATUSES = new Set([408, 429, 502, 503, 504]);

/** A Date, an ISO-8601 string with offset, or undefined (= now for write times). */
export type Time = Date | string | undefined;
export type JSONObject = Record<string, unknown>;

export interface ClientOptions {
  /** Defaults to process.env.REMNEXA_API_KEY. Keep keys server-side. */
  apiKey?: string;
  /** Defaults to REMNEXA_BASE_URL, then http://127.0.0.1:8811. */
  baseURL?: string;
  /** Default namespace for every call; defaults to REMNEXA_NAMESPACE. */
  namespace?: string;
  /** Per-attempt timeout in milliseconds (default 30 000). */
  timeoutMs?: number;
  /** Retries for idempotent calls on 408/429/502/503/504 and network errors (default 3). */
  maxRetries?: number;
  /** Custom fetch (tests, proxies, instrumentation). */
  fetch?: typeof fetch;
}

/** Per-call namespace override. */
export interface NS {
  namespace?: string;
}

interface RequestInit2 {
  body?: unknown;
  params?: Record<string, string | number | boolean | undefined>;
  idempotent?: boolean;
}

function env(name: string): string | undefined {
  const p = (globalThis as { process?: { env?: Record<string, string | undefined> } }).process;
  return p?.env?.[name] || undefined;
}

/** ISO-8601 UTC timestamp; strings pass through (the server validates offsets). */
export function ts(value: Time, fallbackNow = false): string | undefined {
  if (value === undefined) return fallbackNow ? new Date().toISOString() : undefined;
  if (typeof value === "string") return value;
  if (Number.isNaN(value.getTime())) throw new RemnexaError("Invalid Date");
  return value.toISOString();
}

const seg = (v: string): string => encodeURIComponent(String(v));

function dropUndefined<T extends JSONObject>(o: T): T {
  return Object.fromEntries(Object.entries(o).filter(([, v]) => v !== undefined)) as T;
}

const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

export class Remnexa {
  readonly baseURL: string;
  readonly namespace: string | undefined;
  readonly timeoutMs: number;
  readonly maxRetries: number;
  readonly memory: Memory;
  readonly sources: Sources;
  readonly jobs: Jobs;
  readonly methods: Methods;
  readonly outcomes: Outcomes;
  readonly resolutions: Resolutions;
  readonly namespaces: Namespaces;
  readonly claims: Claims;
  #headers: Record<string, string>;
  #fetch: typeof fetch;

  constructor(options: ClientOptions = {}) {
    const key = options.apiKey ?? env("REMNEXA_API_KEY");
    if (!key) {
      throw new RemnexaError(
        "No API key. Pass { apiKey } or set REMNEXA_API_KEY. " +
          "Keys are issued by your Remnexa operator; keep them server-side.",
      );
    }
    this.baseURL = (options.baseURL ?? env("REMNEXA_BASE_URL") ?? DEFAULT_BASE_URL).replace(/\/+$/, "");
    this.namespace = options.namespace ?? env("REMNEXA_NAMESPACE");
    this.timeoutMs = options.timeoutMs ?? DEFAULT_TIMEOUT_MS;
    this.maxRetries = options.maxRetries ?? DEFAULT_MAX_RETRIES;
    this.#fetch = options.fetch ?? globalThis.fetch.bind(globalThis);
    this.#headers = {
      Authorization: `Bearer ${key}`,
      Accept: "application/json",
      "User-Agent": `remnexa-typescript/${VERSION}`,
    };
    this.memory = new Memory(this);
    this.sources = new Sources(this);
    this.jobs = new Jobs(this);
    this.methods = new Methods(this);
    this.outcomes = new Outcomes(this);
    this.resolutions = new Resolutions(this);
    this.namespaces = new Namespaces(this);
    this.claims = new Claims(this);
  }

  /** Never expose the key when logged. */
  toJSON(): JSONObject {
    return { baseURL: this.baseURL, namespace: this.namespace };
  }

  [Symbol.for("nodejs.util.inspect.custom")](): string {
    return `Remnexa(${JSON.stringify(this.toJSON())})`;
  }

  /** @internal */
  ns(namespace?: string): string {
    const n = namespace ?? this.namespace;
    if (!n) throw new RemnexaError("No namespace. Pass { namespace } to the client or the call.");
    return `/v1/namespaces/${seg(n)}`;
  }

  #delay(attempt: number, response?: Response): number {
    const header = response?.headers.get("Retry-After");
    if (header) {
      const s = Number(header);
      if (Number.isFinite(s) && s >= 0) return Math.min(s, 60) * 1000;
    }
    return Math.min(500 * 2 ** attempt, 8000) * (0.5 + Math.random() / 2);
  }

  /** @internal Send one call with retries. Non-idempotent calls are never retried. */
  async request<T = any>(method: string, path: string, init: RequestInit2 = {}): Promise<T> {
    const { body, params, idempotent = true } = init;
    const url = new URL(this.baseURL + path);
    for (const [k, v] of Object.entries(params ?? {})) if (v !== undefined) url.searchParams.set(k, String(v));
    const headers = { ...this.#headers };
    if (body !== undefined) headers["Content-Type"] = "application/json";

    for (let attempt = 0; ; attempt++) {
      let response: Response | undefined;
      try {
        response = await this.#fetch(url, {
          method,
          headers,
          body: body === undefined ? undefined : JSON.stringify(body),
          signal: AbortSignal.timeout(this.timeoutMs),
        });
      } catch (err) {
        if (attempt >= this.maxRetries || !idempotent) {
          const msg = err instanceof Error ? err.message || err.name : String(err);
          throw new APIConnectionError(msg, { cause: err });
        }
      }
      if (response) {
        const retry = !response.ok && idempotent && attempt < this.maxRetries && RETRY_STATUSES.has(response.status);
        if (!retry) return (await parse(response)) as T;
        await response.body?.cancel().catch(() => {});
      }
      await sleep(this.#delay(attempt, response));
    }
  }

  /** Yield every source revision, following the after_id/after_revision cursor. */
  async *iterHistory(opts: NS = {}): AsyncGenerator<JSONObject> {
    let afterId: string | undefined;
    let afterRevision: number | undefined;
    for (;;) {
      const page = (await this.sources.history({ afterId, afterRevision, namespace: opts.namespace })) as any[];
      if (!page?.length) return;
      yield* page;
      const last = page[page.length - 1];
      afterId = last.identifier;
      afterRevision = last.payload.revision;
    }
  }

  async #scanJob(jobId: string, namespace?: string): Promise<JSONObject | undefined> {
    // /jobs is ordered by ID; rescan from page one so state updates are visible.
    let after: string | undefined;
    for (;;) {
      const page = (await this.jobs.list({ after, namespace })) as any[];
      const [found, next] = findJob(page, jobId);
      if (found || next === undefined) return found;
      after = next;
    }
  }

  /** Poll /jobs until the job leaves pending/running. */
  async waitForJob(
    jobId: string,
    opts: NS & { timeoutMs?: number; pollMs?: number } = {},
  ): Promise<JSONObject> {
    const deadline = Date.now() + (opts.timeoutMs ?? 120_000);
    for (;;) {
      const job = await this.#scanJob(jobId, opts.namespace);
      if (job && job.state !== "pending" && job.state !== "running") return job;
      if (Date.now() > deadline) throw new RemnexaError(`Job ${jobId} not finished after ${opts.timeoutMs ?? 120_000}ms`);
      await sleep(opts.pollMs ?? 1000);
    }
  }
}

async function parse(response: Response): Promise<unknown> {
  const text = await response.text();
  let body: unknown = null;
  if (text) {
    try {
      body = JSON.parse(text);
    } catch {
      body = text;
    }
  }
  if (response.ok) return body;
  throw errorFor(response.status, body, response.headers.get("X-Request-ID") ?? undefined);
}

/** @internal [job, undefined] if found; [undefined, cursor] to keep paging; [undefined, undefined] to stop. */
export function findJob(page: any[] | null, jobId: string): [JSONObject | undefined, string | undefined] {
  const items = page ?? [];
  for (const job of items) {
    const ident = job.identifier ?? job.id;
    if (ident === jobId) return [job, undefined];
    if (typeof ident === "string" && ident > jobId) return [undefined, undefined];
  }
  return [undefined, items.length ? items[items.length - 1].identifier : undefined];
}

// ---------------------------------------------------------------- resources

class Resource {
  protected c: Remnexa;
  constructor(client: Remnexa) {
    this.c = client;
  }
}

export interface AddOptions extends NS {
  revision?: number;
  eventTime?: Time;
  /** true (default): PUT /journal, queues extraction, returns a Job. false: PUT /sources, original only. */
  process?: boolean;
}

export interface TimeCut {
  /** "What was true at this moment" (event time). */
  validAt?: Time;
  /** "What did we know at this moment" (record time). */
  knownAt?: Time;
}

/** Write sources for extraction, then search/ask/recall with time cuts. */
export class Memory extends Resource {
  /** Store an original revision. Retrying an identical payload is safe; changing it under the same revision is 409. */
  async add(sourceId: string, text: string, opts: AddOptions = {}): Promise<any> {
    const route = opts.process === false ? "sources" : "journal";
    const body = { revision: opts.revision ?? 1, text, event_time: ts(opts.eventTime, true) };
    return this.c.request("PUT", `${this.c.ns(opts.namespace)}/${route}/${seg(sourceId)}`, { body });
  }

  /** Quoted temporal search over extracted facts. Returns JournalReadout. */
  async search(
    text: string,
    opts: NS & TimeCut & { maxItems?: number; maxChars?: number; semantic?: boolean; graphHops?: number } = {},
  ): Promise<any> {
    const body = dropUndefined({
      text,
      valid_at: ts(opts.validAt, true),
      known_at: ts(opts.knownAt, true),
      max_items: opts.maxItems,
      max_chars: opts.maxChars,
      semantic: opts.semantic,
      graph_hops: opts.graphHops,
    });
    return this.c.request("POST", `${this.c.ns(opts.namespace)}/search`, { body });
  }

  /** Question over curated memory (POST /remember). Returns MemoryReadout. */
  async ask(
    text: string,
    opts: NS & TimeCut & { graphHops?: number; maxNodes?: number; query?: JSONObject } = {},
  ): Promise<any> {
    const body = dropUndefined({
      text,
      query: { valid_at: ts(opts.validAt, true), known_at: ts(opts.knownAt, true), ...opts.query },
      graph_hops: opts.graphHops,
      max_nodes: opts.maxNodes,
    });
    return this.c.request("POST", `${this.c.ns(opts.namespace)}/remember`, { body });
  }

  /** Bounded structured context package (POST /recall). Returns MemoryContext. */
  async recall(
    opts: NS & TimeCut & { topic?: string; kinds?: string[]; maxItems?: number; maxChars?: number; extra?: JSONObject } = {},
  ): Promise<any> {
    const body = dropUndefined({
      valid_at: ts(opts.validAt, true),
      known_at: ts(opts.knownAt, true),
      topic: opts.topic,
      kinds: opts.kinds,
      max_items: opts.maxItems,
      max_chars: opts.maxChars,
      ...opts.extra,
    });
    return this.c.request("POST", `${this.c.ns(opts.namespace)}/recall`, { body });
  }

  /** Exclude a curated record and its dependents from recall (history is kept). */
  async forget(recordId: string, opts: NS = {}): Promise<any> {
    return this.c.request("POST", `${this.c.ns(opts.namespace)}/records/${seg(recordId)}/forget`);
  }

  /** Ledger report for the event interval [start, end). */
  async timeline(opts: NS & { start: Time; end: Time; knownAt?: Time }): Promise<any> {
    const params = { start: ts(opts.start, true), end: ts(opts.end, true), known_at: ts(opts.knownAt, true) };
    return this.c.request("GET", `${this.c.ns(opts.namespace)}/timeline`, { params });
  }
}

/** Exact originals and their revisions. */
export class Sources extends Resource {
  async get(sourceId: string, opts: NS & { revision?: number } = {}): Promise<any> {
    return this.c.request("GET", `${this.c.ns(opts.namespace)}/sources/${seg(sourceId)}`, {
      params: { revision: opts.revision },
    });
  }

  /** Remove all live revisions; a tombstone blocks reuse of this ID. */
  async delete(sourceId: string, opts: NS = {}): Promise<any> {
    return this.c.request("DELETE", `${this.c.ns(opts.namespace)}/sources/${seg(sourceId)}`);
  }

  /** One page ordered by source ID/revision. Empty page = end. */
  async history(opts: NS & { afterId?: string; afterRevision?: number } = {}): Promise<any> {
    return this.c.request("GET", `${this.c.ns(opts.namespace)}/history`, {
      params: { after_id: opts.afterId, after_revision: opts.afterRevision },
    });
  }
}

export class Jobs extends Resource {
  async list(opts: NS & { after?: string } = {}): Promise<any> {
    return this.c.request("GET", `${this.c.ns(opts.namespace)}/jobs`, { params: { after: opts.after } });
  }
}

export interface MethodInput extends NS {
  identifier: string;
  source: JSONObject;
  task: string;
  plan: string;
  conditions: string[];
  previous?: string;
}

/** Candidate procedures; eligible only after matching outcome evidence. */
export class Methods extends Resource {
  async create(input: MethodInput): Promise<any> {
    const { namespace, ...rest } = input;
    return this.c.request("POST", `${this.c.ns(namespace)}/methods`, { body: dropUndefined(rest), idempotent: false });
  }

  /** Returns MethodChoice. Empty or incomplete is NOT permission to run anything. */
  async select(conditions: string[], opts: NS = {}): Promise<any> {
    return this.c.request("POST", `${this.c.ns(opts.namespace)}/methods/select`, { body: { conditions } });
  }
}

export interface OutcomeInput extends NS {
  identifier: string;
  source: JSONObject;
  method_id: string;
  task: string;
  actions: string[];
  conditions: string[];
  result: string;
  quote: string;
  [extra: string]: unknown;
}

export class Outcomes extends Resource {
  /** Record passed/failed feedback after the host has actually checked the result. */
  async create(input: OutcomeInput): Promise<any> {
    const { namespace, ...rest } = input;
    return this.c.request("POST", `${this.c.ns(namespace)}/outcomes`, { body: rest, idempotent: false });
  }
}

export class Resolutions extends Resource {
  /** Explicit choice between competing facts (see API reference for fields). */
  async create(body: JSONObject, opts: NS = {}): Promise<any> {
    return this.c.request("POST", `${this.c.ns(opts.namespace)}/resolutions`, { body, idempotent: false });
  }
}

export class Namespaces extends Resource {
  /** Namespaces this key can see. */
  async list(): Promise<any> {
    return this.c.request("GET", "/v1/namespaces");
  }
}

export class Claims extends Resource {
  /**
   * Cited claims from uploaded documents: each hit carries citation.document_version
   * (sha256 of the exact original) and spans. `outcome` explains an empty answer;
   * `below_threshold` means only matches under `minScore` (a floor on the fused
   * RRF score) existed, counted in `dropped_by_threshold`.
   */
  async search(
    text: string,
    opts: NS & { documents?: string[]; limit?: number; maxChars?: number; minScore?: number } = {},
  ): Promise<any> {
    const body = dropUndefined({
      text,
      documents: opts.documents,
      limit: opts.limit,
      max_chars: opts.maxChars,
      min_score: opts.minScore,
    });
    return this.c.request("POST", `${this.c.ns(opts.namespace)}/content/claims/search`, { body });
  }
}

/** Build an EvidenceRef from a SourceEntry (never invent the hash). */
export function evidenceRef(entry: any): JSONObject {
  return {
    source: "remnexa-upload",
    ref: entry.identifier,
    revision: String(entry.payload.revision),
    sha256: entry.sha256,
  };
}
