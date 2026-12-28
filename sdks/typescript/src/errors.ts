/** Canonical language-neutral StrataDB SDK error taxonomy (`specs/client-behavior.md` §7). */

export type StrataErrorKind =
  | "VersionConflict"
  | "ConditionFailed"
  | "IdempotencyConflict"
  | "PatchFailed"
  | "NotFound"
  | "KeyspaceNotFound"
  | "KeyspaceDropped"
  | "IndexNotQueryable"
  | "LimitExceeded"
  | "InvalidArgument"
  | "PositionExpired"
  | "Deserialization"
  | "PoisonStop"
  | "Timeout"
  | "Unauthenticated"
  | "PermissionDenied"
  | "RateLimited"
  | "Unavailable"
  | "Internal";

export class StrataError extends Error {
  readonly kind: StrataErrorKind;
  readonly reason: string;
  readonly outcomeUnknown: boolean;
  readonly attempts: number;
  readonly retryAfterMs?: number;

  constructor(
    kind: StrataErrorKind,
    message: string,
    opts?: {
      reason?: string;
      outcomeUnknown?: boolean;
      attempts?: number;
      retryAfterMs?: number;
    },
  ) {
    super(message);
    this.name = "StrataError";
    this.kind = kind;
    this.reason = opts?.reason ?? kind;
    this.outcomeUnknown = opts?.outcomeUnknown ?? false;
    this.attempts = opts?.attempts ?? 1;
    this.retryAfterMs = opts?.retryAfterMs;
  }
}

export function mapHttpStatusToError(
  status: number,
  body: Record<string, unknown> | null,
  attempts: number,
): StrataError {
  const reason = typeof body?.reason === "string" ? body.reason : "";
  const message = typeof body?.message === "string"
    ? body.message
    : `HTTP ${status}`;
  const meta = (body?.metadata && typeof body.metadata === "object")
    ? (body.metadata as Record<string, unknown>)
    : undefined;
  const rawRetry = meta?.retry_after_ms;
  const retryAfterMs = typeof rawRetry === "string"
    ? Number.parseInt(rawRetry, 10)
    : typeof rawRetry === "number"
    ? rawRetry
    : undefined;

  let kind: StrataErrorKind = "Internal";
  if (status === 409 && reason === "IDEMPOTENCY_CONFLICT") {
    kind = "IdempotencyConflict";
  } else if (status === 409) {
    kind = "VersionConflict";
  } else if (status === 412 && reason === "CONDITION_FAILED") {
    kind = "ConditionFailed";
  } else if (status === 412) {
    kind = "PatchFailed";
  } else if (status === 404 && reason === "KEYSPACE_NOT_FOUND") {
    kind = "KeyspaceNotFound";
  } else if (status === 404) {
    kind = "NotFound";
  } else if (status === 400) {
    kind = "InvalidArgument";
  } else if (status === 401) {
    kind = "Unauthenticated";
  } else if (status === 403) {
    kind = "PermissionDenied";
  } else if (status === 429) {
    kind = "RateLimited";
  } else if (status === 503) {
    kind = "Unavailable";
  }

  return new StrataError(kind, message, {
    reason,
    attempts,
    retryAfterMs: Number.isFinite(retryAfterMs) ? retryAfterMs : undefined,
  });
}
