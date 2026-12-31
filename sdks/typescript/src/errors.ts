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
  | "Moved"
  | "NotOwner"
  | "Deserialization"
  | "PoisonStop"
  | "Timeout"
  | "Unauthenticated"
  | "PermissionDenied"
  | "RateLimited"
  | "Unavailable"
  | "Internal";

export interface StrataErrorOptions {
  readonly reason?: string;
  readonly outcomeUnknown?: boolean;
  readonly attempts?: number;
  readonly retryAfterMs?: number;
  readonly redirectEndpoint?: string;
  readonly routingVersion?: number;
  readonly namespace?: string;
  readonly requiredLevel?: string;
}

export class StrataError extends Error {
  readonly kind: StrataErrorKind;
  readonly reason: string;
  readonly outcomeUnknown: boolean;
  readonly attempts: number;
  readonly retryAfterMs?: number;
  readonly redirectEndpoint?: string;
  readonly routingVersion?: number;
  readonly namespace?: string;
  readonly requiredLevel?: string;

  constructor(
    kind: StrataErrorKind,
    message: string,
    opts?: StrataErrorOptions,
  ) {
    super(message);
    this.name = "StrataError";
    this.kind = kind;
    this.reason = opts?.reason ?? kind;
    this.outcomeUnknown = opts?.outcomeUnknown ?? false;
    this.attempts = opts?.attempts ?? 1;
    this.retryAfterMs = opts?.retryAfterMs;
    this.redirectEndpoint = opts?.redirectEndpoint;
    this.routingVersion = opts?.routingVersion;
    this.namespace = opts?.namespace;
    this.requiredLevel = opts?.requiredLevel;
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
  const rawRetry = body?.retry_after_ms ?? meta?.retry_after_ms;
  const retryAfterMs = typeof rawRetry === "string"
    ? Number.parseInt(rawRetry, 10)
    : typeof rawRetry === "number"
    ? rawRetry
    : undefined;

  let redirectEndpoint: string | undefined;
  let routingVersion: number | undefined;
  const redirectObj = (body?.moved && typeof body.moved === "object")
    ? (body.moved as Record<string, unknown>)
    : (body?.not_owner && typeof body.not_owner === "object")
    ? (body.not_owner as Record<string, unknown>)
    : undefined;
  if (redirectObj) {
    if (typeof redirectObj.owner_addr === "string") {
      redirectEndpoint = redirectObj.owner_addr;
    }
    if (typeof redirectObj.routing_version === "number") {
      routingVersion = redirectObj.routing_version;
    }
  }
  if (!redirectEndpoint && typeof meta?.owner_addr === "string") {
    redirectEndpoint = meta.owner_addr;
  }

  let kind: StrataErrorKind = "Internal";
  if (status === 410 || reason === "POSITION_EXPIRED") {
    kind = "PositionExpired";
  } else if (reason === "MOVED" || body?.moved !== undefined) {
    kind = "Moved";
  } else if (reason === "NOT_OWNER" || body?.not_owner !== undefined) {
    kind = "NotOwner";
  } else if (status === 409 && reason === "IDEMPOTENCY_CONFLICT") {
    kind = "IdempotencyConflict";
  } else if (
    (status === 409 || status === 412) && reason === "CONDITION_FAILED"
  ) {
    kind = "ConditionFailed";
  } else if (status === 409) {
    kind = "VersionConflict";
  } else if (status === 412) {
    kind = "PatchFailed";
  } else if (status === 404 && reason === "KEYSPACE_DROPPED") {
    kind = "KeyspaceDropped";
  } else if (status === 404 && reason === "KEYSPACE_NOT_FOUND") {
    kind = "KeyspaceNotFound";
  } else if (status === 404) {
    kind = "NotFound";
  } else if (status === 400 && reason === "LIMIT_EXCEEDED") {
    kind = "LimitExceeded";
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
    redirectEndpoint,
    routingVersion,
    namespace: typeof meta?.namespace === "string" ? meta.namespace : undefined,
    requiredLevel: typeof meta?.required_level === "string"
      ? meta.required_level
      : undefined,
  });
}
