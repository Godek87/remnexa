/** Typed errors mapped from Remnexa HTTP statuses (see https://remnexa-site.davletvm.workers.dev/developers#reference). */

export class RemnexaError extends Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = new.target.name;
  }
}

/** The request never produced an HTTP response (DNS, TLS, timeout, reset). */
export class APIConnectionError extends RemnexaError {}

/** The server answered with a non-2xx status. */
export class APIStatusError extends RemnexaError {
  readonly status: number;
  readonly body: unknown;
  readonly requestId: string | undefined;
  /** From the error envelope: may the identical request be retried? */
  readonly retryable: boolean | undefined;
  /** From the error envelope, e.g. "retry_with_backoff", "fix_request", "ask_operator". */
  readonly agentAction: string | undefined;

  constructor(message: string, status: number, body?: unknown, requestId?: string) {
    super(`${status}: ${message}${requestId ? ` (request_id=${requestId})` : ""}`);
    this.status = status;
    this.body = body;
    this.requestId = requestId;
    const envelope = (body && typeof body === "object" ? body : {}) as Record<string, unknown>;
    this.retryable = typeof envelope.retryable === "boolean" ? envelope.retryable : undefined;
    this.agentAction = typeof envelope.agent_action === "string" ? envelope.agent_action : undefined;
  }
}

/** 401 - missing, malformed, unknown, rotated or revoked key. */
export class AuthenticationError extends APIStatusError {}
/** 403 - namespace, action, source or export not granted to this key. */
export class PermissionDeniedError extends APIStatusError {}
/** 404 - source unavailable; check ID, revision and namespace. */
export class NotFoundError extends APIStatusError {}
/** 408 - request body deadline exceeded. */
export class RequestTimeoutError extends APIStatusError {}
/** 409 - conflicting revision/ID or concurrent change; read and reconcile. */
export class ConflictError extends APIStatusError {}
/** 413 - HTTP body too large (128 KiB limit). */
export class PayloadTooLargeError extends APIStatusError {}
/** 422 - schema or domain input invalid; do not retry unchanged. */
export class UnprocessableEntityError extends APIStatusError {}
/** 429 - rate or memory capacity bound. */
export class RateLimitError extends APIStatusError {}
/** 503 - dependency unavailable or concurrency exhausted. */
export class ServiceUnavailableError extends APIStatusError {}
/** Other 5xx responses. */
export class InternalServerError extends APIStatusError {}

const BY_STATUS: Record<number, typeof APIStatusError> = {
  401: AuthenticationError,
  403: PermissionDeniedError,
  404: NotFoundError,
  408: RequestTimeoutError,
  409: ConflictError,
  413: PayloadTooLargeError,
  422: UnprocessableEntityError,
  429: RateLimitError,
  503: ServiceUnavailableError,
};

/** Build the most specific error; bodies use either `error` or `detail`. */
export function errorFor(status: number, body: unknown, requestId?: string): APIStatusError {
  let message: unknown;
  if (body && typeof body === "object" && !Array.isArray(body)) {
    const b = body as Record<string, unknown>;
    message = b.error ?? b.detail;
  }
  if (message == null) message = typeof body === "string" && body ? body : `HTTP ${status}`;
  if (typeof message !== "string") message = JSON.stringify(message);
  const Cls = BY_STATUS[status] ?? (status >= 500 ? InternalServerError : APIStatusError);
  return new Cls(message as string, status, body, requestId);
}
