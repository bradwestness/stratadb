package io.stratadb.client;

import java.util.Map;

/** Canonical language-neutral StrataDB SDK exception ({@code specs/client-behavior.md} §7). */
public final class StrataException extends RuntimeException {
    private static final long serialVersionUID = 1L;
    private final String kind;
    private final String reason;
    private final boolean outcomeUnknown;
    private final int attempts;
    private final Integer retryAfterMs;
    private final String redirectEndpoint;
    private final Long routingVersion;
    private final String namespace;
    private final String requiredLevel;

    public StrataException(String kind, String message) {
        this(kind, message, kind, false, 1, null, null, null, null, null);
    }

    public StrataException(
            String kind,
            String message,
            String reason,
            boolean outcomeUnknown,
            int attempts,
            Integer retryAfterMs) {
        this(kind, message, reason, outcomeUnknown, attempts, retryAfterMs, null, null, null, null);
    }

    public StrataException(
            String kind,
            String message,
            String reason,
            boolean outcomeUnknown,
            int attempts,
            Integer retryAfterMs,
            String redirectEndpoint,
            Long routingVersion,
            String namespace,
            String requiredLevel) {
        super(message);
        this.kind = kind;
        this.reason = reason == null ? kind : reason;
        this.outcomeUnknown = outcomeUnknown;
        this.attempts = attempts;
        this.retryAfterMs = retryAfterMs;
        this.redirectEndpoint = redirectEndpoint;
        this.routingVersion = routingVersion;
        this.namespace = namespace;
        this.requiredLevel = requiredLevel;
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

    public String redirectEndpoint() {
        return redirectEndpoint;
    }

    public Long routingVersion() {
        return routingVersion;
    }

    public String namespace() {
        return namespace;
    }

    public String requiredLevel() {
        return requiredLevel;
    }

    public static StrataException fromHttpStatus(int status, Map<String, Object> body, int attempts) {
        String reason = body != null && body.get("reason") instanceof String s ? s : "";
        String message =
                body != null && body.get("message") instanceof String s ? s : ("HTTP " + status);
        Map<?, ?> meta =
                body != null && body.get("metadata") instanceof Map<?, ?> m ? m : Map.of();
        Integer retryAfter = parseInt(body != null ? body.get("retry_after_ms") : null);
        if (retryAfter == null) {
            retryAfter = parseInt(meta.get("retry_after_ms"));
        }

        String redirectEndpoint = null;
        Long routingVersion = null;
        Map<?, ?> redir = null;
        if (body != null && body.get("moved") instanceof Map<?, ?> m) {
            redir = m;
        } else if (body != null && body.get("not_owner") instanceof Map<?, ?> m) {
            redir = m;
        }
        if (redir != null) {
            if (redir.get("owner_addr") instanceof String oa) {
                redirectEndpoint = oa;
            }
            if (redir.get("routing_version") instanceof Number rv) {
                routingVersion = rv.longValue();
            }
        }
        if (redirectEndpoint == null && meta.get("owner_addr") instanceof String oa) {
            redirectEndpoint = oa;
        }
        String ns = meta.get("namespace") instanceof String s ? s : null;
        String reqLevel = meta.get("required_level") instanceof String s ? s : null;

        String kind = "Internal";
        if (status == 410 || "POSITION_EXPIRED".equals(reason)) {
            kind = "PositionExpired";
        } else if ("MOVED".equals(reason) || (body != null && body.containsKey("moved"))) {
            kind = "Moved";
        } else if ("NOT_OWNER".equals(reason) || (body != null && body.containsKey("not_owner"))) {
            kind = "NotOwner";
        } else if (status == 409 && "IDEMPOTENCY_CONFLICT".equals(reason)) {
            kind = "IdempotencyConflict";
        } else if ((status == 409 || status == 412) && "CONDITION_FAILED".equals(reason)) {
            kind = "ConditionFailed";
        } else if (status == 409) {
            kind = "VersionConflict";
        } else if (status == 412) {
            kind = "PatchFailed";
        } else if (status == 404 && "KEYSPACE_DROPPED".equals(reason)) {
            kind = "KeyspaceDropped";
        } else if (status == 404 && "KEYSPACE_NOT_FOUND".equals(reason)) {
            kind = "KeyspaceNotFound";
        } else if (status == 404) {
            kind = "NotFound";
        } else if (status == 400 && "LIMIT_EXCEEDED".equals(reason)) {
            kind = "LimitExceeded";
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
        return new StrataException(
                kind,
                message,
                reason,
                false,
                attempts,
                retryAfter,
                redirectEndpoint,
                routingVersion,
                ns,
                reqLevel);
    }

    private static Integer parseInt(Object raw) {
        if (raw instanceof Number n) {
            return n.intValue();
        }
        if (raw instanceof String s) {
            try {
                return Integer.parseInt(s);
            } catch (NumberFormatException ignored) {
                return null;
            }
        }
        return null;
    }

    static void verifyAchievedDurability(Object requested, Map<String, Object> parsed, int attempts) {
        if (!isArchivedDurability(requested)) {
            return;
        }
        if (!isArchivedDurability(parsed.get("achieved_durability"))) {
            throw new StrataException(
                    "Unavailable",
                    "server did not confirm requested ARCHIVED durability",
                    "ARCHIVE_DURABILITY_UNCONFIRMED",
                    true,
                    attempts,
                    null);
        }
    }

    private static boolean isArchivedDurability(Object val) {
        if (val instanceof Number n) {
            return n.intValue() == 2;
        }
        if (val instanceof String s) {
            String lower = s.trim().toLowerCase(java.util.Locale.ROOT);
            return "archived".equals(lower) || "durability_archived".equals(lower);
        }
        return false;
    }
}
