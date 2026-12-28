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

    public StrataException(
        string kind,
        string message,
        string? reason = null,
        bool outcomeUnknown = false,
        int attempts = 1,
        int? retryAfterMs = null)
        : base(message)
    {
        Kind = kind;
        Reason = reason ?? kind;
        OutcomeUnknown = outcomeUnknown;
        Attempts = attempts;
        RetryAfterMs = retryAfterMs;
    }

    public static StrataException FromHttpStatus(int status, JsonElement? body, int attempts)
    {
        var reason = TryGetString(body, "reason") ?? "";
        var message = TryGetString(body, "message") ?? $"HTTP {status}";
        int? retryAfterMs = null;
        if (body is { ValueKind: JsonValueKind.Object } obj &&
            obj.TryGetProperty("metadata", out var meta) &&
            meta.ValueKind == JsonValueKind.Object &&
            meta.TryGetProperty("retry_after_ms", out var rawRetry))
        {
            if (rawRetry.ValueKind == JsonValueKind.String && int.TryParse(rawRetry.GetString(), out var parsed))
            {
                retryAfterMs = parsed;
            }
            else if (rawRetry.ValueKind == JsonValueKind.Number && rawRetry.TryGetInt32(out var num))
            {
                retryAfterMs = num;
            }
        }

        var kind = (status, reason) switch
        {
            (409, "IDEMPOTENCY_CONFLICT") => "IdempotencyConflict",
            (409, _) => "VersionConflict",
            (412, "CONDITION_FAILED") => "ConditionFailed",
            (412, _) => "PatchFailed",
            (404, "KEYSPACE_NOT_FOUND") => "KeyspaceNotFound",
            (404, _) => "NotFound",
            (400, _) => "InvalidArgument",
            (401, _) => "Unauthenticated",
            (403, _) => "PermissionDenied",
            (429, _) => "RateLimited",
            (503, _) => "Unavailable",
            _ => "Internal",
        };

        return new StrataException(kind, message, reason, false, attempts, retryAfterMs);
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
}
