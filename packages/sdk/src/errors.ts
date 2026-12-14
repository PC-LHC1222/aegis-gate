/**
 * Typed error hierarchy for aegis-gate HTTP & gateway policy failures.
 */

export interface AegisErrorOptions {
  status: number;
  errorType?: string;
  traceId?: string;
  body?: unknown;
  cause?: unknown;
}

export class AegisError extends Error {
  public readonly status: number;
  public readonly errorType: string | undefined;
  public readonly traceId: string | undefined;
  public readonly body: unknown;

  constructor(message: string, options: AegisErrorOptions) {
    super(message, options.cause !== undefined ? { cause: options.cause } : undefined);
    this.name = "AegisError";
    this.status = options.status;
    this.errorType = options.errorType;
    this.traceId = options.traceId;
    this.body = options.body;
    Object.setPrototypeOf(this, new.target.prototype);
  }
}

export class AegisAuthError extends AegisError {
  constructor(message: string, options: AegisErrorOptions) {
    super(message, options);
    this.name = "AegisAuthError";
  }
}

export class AegisRateLimitError extends AegisError {
  public readonly retryAfterSeconds: number | undefined;

  constructor(
    message: string,
    options: AegisErrorOptions & { retryAfterSeconds?: number },
  ) {
    super(message, options);
    this.name = "AegisRateLimitError";
    this.retryAfterSeconds = options.retryAfterSeconds;
  }
}

export class AegisBudgetExceededError extends AegisError {
  constructor(message: string, options: AegisErrorOptions) {
    super(message, options);
    this.name = "AegisBudgetExceededError";
  }
}

export class AegisGuardrailError extends AegisError {
  public readonly guardrails: string[];

  constructor(
    message: string,
    options: AegisErrorOptions & { guardrails?: string[] },
  ) {
    super(message, options);
    this.name = "AegisGuardrailError";
    this.guardrails = options.guardrails ?? [];
  }
}

export class AegisUpstreamError extends AegisError {
  constructor(message: string, options: AegisErrorOptions) {
    super(message, options);
    this.name = "AegisUpstreamError";
  }
}

interface ParsedErrorBody {
  message: string;
  errorType?: string;
}

function extractErrorDetails(body: unknown, status: number): ParsedErrorBody {
  if (typeof body === "object" && body !== null) {
    const rec = body as Record<string, unknown>;
    const inner = rec["error"];
    if (typeof inner === "object" && inner !== null) {
      const innerRec = inner as Record<string, unknown>;
      const msg =
        typeof innerRec["message"] === "string"
          ? innerRec["message"]
          : `aegis-gate request failed with HTTP ${status}`;
      const errType =
        typeof innerRec["type"] === "string" ? innerRec["type"] : undefined;
      return { message: msg, errorType: errType };
    }
    if (typeof rec["message"] === "string") {
      return { message: rec["message"] };
    }
  }
  if (typeof body === "string" && body.trim().length > 0) {
    return { message: body.trim() };
  }
  return { message: `aegis-gate request failed with HTTP ${status}` };
}

function parseRetryAfter(headers: Headers): number | undefined {
  const raw = headers.get("retry-after");
  if (!raw) return undefined;
  const num = Number(raw);
  if (Number.isFinite(num) && num >= 0) {
    return num;
  }
  return undefined;
}

/**
 * Map an HTTP error response from aegis-gate into the most specific typed AegisError subclass.
 */
export function buildAegisError(
  status: number,
  body: unknown,
  headers: Headers,
): AegisError {
  const { message, errorType } = extractErrorDetails(body, status);
  const traceId = headers.get("x-aegis-trace-id") ?? undefined;
  const guardrailsHeader = headers.get("x-aegis-guardrails");
  const guardrails = guardrailsHeader
    ? guardrailsHeader
        .split(",")
        .map((s) => s.trim())
        .filter((s) => s.length > 0)
    : [];

  const baseOpts: AegisErrorOptions = {
    status,
    errorType,
    traceId,
    body,
  };

  if (status === 401 || status === 403) {
    return new AegisAuthError(message, baseOpts);
  }
  if (status === 402 || errorType === "budget_exceeded") {
    return new AegisBudgetExceededError(message, baseOpts);
  }
  if (status === 429 || errorType === "rate_limit_error") {
    return new AegisRateLimitError(message, {
      ...baseOpts,
      retryAfterSeconds: parseRetryAfter(headers),
    });
  }
  if (
    errorType === "guardrail_violation" ||
    status === 422 ||
    (status === 400 && guardrails.length > 0)
  ) {
    return new AegisGuardrailError(message, { ...baseOpts, guardrails });
  }
  if (status === 502 || status === 503 || status === 504) {
    return new AegisUpstreamError(message, baseOpts);
  }

  return new AegisError(message, baseOpts);
}
