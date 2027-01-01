using System.Text.Json;

namespace StrataDb.Client;

/// <summary>Canonical language-neutral StrataDB SDK exception (<c>specs/client-behavior.md</c> §7).</summary>
public sealed class StrataException : Exception
{
    public string Kind { get; }
    public string Reason { get; }
    public bool OutcomeUnknown { get; }
    public int Attempts { get; }
    public int? RetryAfterMs { get; }
    public string? Namespace { get; }
    public string? RequiredLevel { get; }
    public string? RedirectEndpoint { get; }
    public ulong? RoutingVersion { get; }

    public StrataException(
        string kind,
        string message,
        string? reason = null,
        bool outcomeUnknown = false,
        int attempts = 1,
        int? retryAfterMs = null,
        string? @namespace = null,
        string? requiredLevel = null,
        string? redirectEndpoint = null,
        ulong? routingVersion = null)
        : base(message)
    {
        Kind = kind;
        Reason = reason ?? kind;
        OutcomeUnknown = outcomeUnknown;
        Attempts = attempts;
        RetryAfterMs = retryAfterMs;
        Namespace = @namespace;
        RequiredLevel = requiredLevel;
        RedirectEndpoint = redirectEndpoint;
        RoutingVersion = routingVersion;
    }

    public static StrataException FromHttpStatus(int status, JsonElement? body, int attempts)
    {
        var reason = TryGetString(body, "reason") ?? "";
        var message = TryGetString(body, "message") ?? $"HTTP {status}";
        var retryAfterMs = ExtractRetryAfterMs(body);
        var ns = TryGetMetadataString(body, "namespace");
        var requiredLevel = TryGetMetadataString(body, "required_level");
        var (redirectEndpoint, routingVersion) = ExtractRedirect(body);

        var kind = (status, reason) switch
        {
            (409, "IDEMPOTENCY_CONFLICT") => "IdempotencyConflict",
            (409, "CONDITION_FAILED") => "ConditionFailed",
            (409, _) => "VersionConflict",
            (410, _) or (_, "POSITION_EXPIRED") => "PositionExpired",
            (412, "MOVED") => "Moved",
            (412, "NOT_OWNER") => "NotOwner",
            (412, "CONDITION_FAILED") => "ConditionFailed",
            (412, _) => "PatchFailed",
            (404, "KEYSPACE_DROPPED") => "KeyspaceDropped",
            (404, "KEYSPACE_NOT_FOUND") => "KeyspaceNotFound",
            (404, _) => "DocumentNotFound",
            (400, "LIMIT_EXCEEDED") => "LimitExceeded",
            (400, _) => "InvalidRequest",
            (401, _) => "Unauthenticated",
            (403, _) => "PermissionDenied",
            (429, _) => "RateLimited",
            (503, _) => "Unavailable",
            _ => "Internal",
        };

        return new StrataException(
            kind,
            message,
            reason,
            outcomeUnknown: false,
            attempts: attempts,
            retryAfterMs: retryAfterMs,
            @namespace: ns,
            requiredLevel: requiredLevel,
            redirectEndpoint: redirectEndpoint,
            routingVersion: routingVersion);
    }

    private static int? ExtractRetryAfterMs(JsonElement? body)
    {
        if (body is not { ValueKind: JsonValueKind.Object } obj)
        {
            return null;
        }
        if (obj.TryGetProperty("retry_after_ms", out var top) && top.ValueKind == JsonValueKind.Number && top.TryGetInt32(out var topVal))
        {
            return topVal;
        }
        if (obj.TryGetProperty("metadata", out var meta) &&
            meta.ValueKind == JsonValueKind.Object &&
            meta.TryGetProperty("retry_after_ms", out var rawRetry))
        {
            if (rawRetry.ValueKind == JsonValueKind.String && int.TryParse(rawRetry.GetString(), out var parsed))
            {
                return parsed;
            }
            if (rawRetry.ValueKind == JsonValueKind.Number && rawRetry.TryGetInt32(out var num))
            {
                return num;
            }
        }
        return null;
    }

    private static (string?, ulong?) ExtractRedirect(JsonElement? body)
    {
        if (body is not { ValueKind: JsonValueKind.Object } obj)
        {
            return (null, null);
        }
        if (obj.TryGetProperty("not_owner", out var no) && no.ValueKind == JsonValueKind.Object)
        {
            var owner = TryGetString(no, "owner_node");
            if (!string.IsNullOrWhiteSpace(owner))
            {
                return (owner, null);
            }
        }
        if (obj.TryGetProperty("moved", out var mv) && mv.ValueKind == JsonValueKind.Object)
        {
            ulong? rv = mv.TryGetProperty("routing_version", out var v) && v.TryGetUInt64(out var parsed) ? parsed : null;
            if (mv.TryGetProperty("partitions", out var parts) && parts.ValueKind == JsonValueKind.Array)
            {
                foreach (var p in parts.EnumerateArray())
                {
                    var addr = TryGetString(p, "owner_addr");
                    if (!string.IsNullOrWhiteSpace(addr))
                    {
                        return (addr, rv);
                    }
                }
            }
            return (null, rv);
        }
        return (null, null);
    }

    private static string? TryGetMetadataString(JsonElement? body, string key)
    {
        if (body is { ValueKind: JsonValueKind.Object } obj &&
            obj.TryGetProperty("metadata", out var meta) &&
            meta.ValueKind == JsonValueKind.Object)
        {
            return TryGetString(meta, key);
        }
        return null;
    }

    private static string? TryGetString(JsonElement? body, string prop)
    {
        if (body is { ValueKind: JsonValueKind.Object } obj &&
            obj.TryGetProperty(prop, out var val) &&
            val.ValueKind == JsonValueKind.String)
        {
            return val.GetString();
        }
        return null;
    }

    internal static void VerifyAchievedDurability(System.Text.Json.Nodes.JsonNode? requested, JsonElement parsed, int attempts)
    {
        if (!IsArchivedNode(requested))
        {
            return;
        }
        if (parsed.ValueKind != JsonValueKind.Object ||
            !parsed.TryGetProperty("achieved_durability", out var ach) ||
            !IsArchivedElement(ach))
        {
            throw new StrataException(
                "Unavailable",
                "server did not confirm requested ARCHIVED durability",
                "ARCHIVE_DURABILITY_UNCONFIRMED",
                outcomeUnknown: true,
                attempts: attempts);
        }
    }

    private static bool IsArchivedNode(System.Text.Json.Nodes.JsonNode? node)
    {
        if (node is not System.Text.Json.Nodes.JsonValue val) return false;
        if (val.TryGetValue<int>(out var i)) return i == 2;
        if (val.TryGetValue<long>(out var l)) return l == 2L;
        if (val.TryGetValue<uint>(out var u)) return u == 2U;
        if (val.TryGetValue<ulong>(out var ul)) return ul == 2UL;
        if (val.TryGetValue<JsonElement>(out var je)) return IsArchivedElement(je);
        if (val.TryGetValue<string>(out var s))
        {
            var t = s.Trim();
            return t.Equals("archived", StringComparison.OrdinalIgnoreCase) ||
                   t.Equals("durability_archived", StringComparison.OrdinalIgnoreCase);
        }
        return false;
    }

    private static bool IsArchivedElement(JsonElement el)
    {
        if (el.ValueKind == JsonValueKind.Number && el.TryGetInt32(out var n)) return n == 2;
        if (el.ValueKind == JsonValueKind.String)
        {
            var t = (el.GetString() ?? "").Trim();
            return t.Equals("archived", StringComparison.OrdinalIgnoreCase) ||
                   t.Equals("durability_archived", StringComparison.OrdinalIgnoreCase);
        }
        return false;
    }
}
