package io.stratadb.client;

import java.util.Map;

/** Canonical language-neutral StrataDB SDK exception ({@code specs/client-behavior.md} §7). */
public final class StrataException extends RuntimeException {
    private final String kind;
    private final String reason;
    private final boolean outcomeUnknown;
    private final int attempts;
    private final Integer retryAfterMs;

    public StrataException(String kind, String message) {
        this(kind, message, kind, false, 1, null);
    }

    public StrataException(
            String kind,
            String message,
            String reason,
            boolean outcomeUnknown,
            int attempts,
            Integer retryAfterMs) {
        super(message);
        this.kind = kind;
        this.reason = reason == null ? kind : reason;
        this.outcomeUnknown = outcomeUnknown;
        this.attempts = attempts;
        this.retryAfterMs = retryAfterMs;
    }

    public String kind() {
        return kind;
    }

    public String reason() {
        return reason;
    }

    public boolean outcomeUnknown() {
        return outcomeUnknown;
    }

    public int attempts() {
        return attempts;
    }

    public Integer retryAfterMs() {
        return retryAfterMs;
    }

    @SuppressWarnings("unchecked")
    public static StrataException fromHttpStatus(int status, Map<String, Object> body, int attempts) {
        String reason = body != null && body.get("reason") instanceof String s ? s : "";
        String message =
                body != null && body.get("message") instanceof String s ? s : ("HTTP " + status);
        Integer retryAfter = null;
        if (body != null && body.get("metadata") instanceof Map<?, ?> meta) {
            Object raw = meta.get("retry_after_ms");
            if (raw instanceof String rs) {
                try {
                    retryAfter = Integer.parseInt(rs);
                } catch (NumberFormatException ignored) {
                    retryAfter = null;
                }
            } else if (raw instanceof Number rn) {
                retryAfter = rn.intValue();
            }
        }

        String kind = "Internal";
        if (status == 409 && "IDEMPOTENCY_CONFLICT".equals(reason)) {
            kind = "IdempotencyConflict";
        } else if (status == 409) {
            kind = "VersionConflict";
        } else if (status == 412 && "CONDITION_FAILED".equals(reason)) {
            kind = "ConditionFailed";
        } else if (status == 412) {
            kind = "PatchFailed";
        } else if (status == 404 && "KEYSPACE_NOT_FOUND".equals(reason)) {
            kind = "KeyspaceNotFound";
        } else if (status == 404) {
            kind = "NotFound";
        } else if (status == 400) {
            kind = "InvalidArgument";
        } else if (status == 401) {
            kind = "Unauthenticated";
        } else if (status == 403) {
            kind = "PermissionDenied";
        } else if (status == 429) {
            kind = "RateLimited";
        } else if (status == 503) {
            kind = "Unavailable";
        }
        return new StrataException(kind, message, reason, false, attempts, retryAfter);
    }
}
