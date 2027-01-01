using System.Text.Json;
using System.Text.Json.Nodes;

namespace StrataDb.Client;

/// <summary>Configuration options for <see cref="StrataClient"/> matching <c>specs/client-behavior.md</c> §1–§2 defaults.</summary>
public sealed record StrataClientOptions
{
    public required string BaseUrl { get; init; }
    public IReadOnlyList<string> AdditionalEndpoints { get; init; } = [];
    public string DefaultNamespace { get; init; } = "default";
    public string DefaultKeyspace { get; init; } = "default";
    public string? Zone { get; init; }
    public bool ValidateOnStart { get; init; } = true;
    public IReadOnlyList<string> PreRegisteredKeyspaces { get; init; } = [];
    public int MaxRetries { get; init; } = 49;
    public TimeSpan OperationTimeout { get; init; } = TimeSpan.FromSeconds(30);
    public TimeSpan AttemptTimeout { get; init; } = TimeSpan.FromSeconds(5);
    public TimeSpan WriteRetryWindow { get; init; } = TimeSpan.FromMinutes(4);
    public TimeSpan Timeout { get; init; } = TimeSpan.FromSeconds(30);
    public string? BearerToken { get; init; }
    public TokenProvider? TokenProvider { get; init; }
    public TimeSpan TokenRefreshAhead { get; init; } = TimeSpan.FromMinutes(5);
    public string FieldNamingPolicy { get; init; } = "camelCase";
    public JsonSerializerOptions? SerializerOptions { get; init; }

    public override string ToString() =>
        $"StrataClientOptions {{ BaseUrl = {BaseUrl}, DefaultNamespace = {DefaultNamespace}, DefaultKeyspace = {DefaultKeyspace}, BearerToken = {(BearerToken is null ? "null" : "<redacted>")} }}";
}

/// <summary>Typed hierarchical document key tuple (rejects naive <see cref="DateTime"/> per §3).</summary>
public sealed class StrataKey
{
    public IReadOnlyList<object> Components { get; }

    public StrataKey(IReadOnlyList<object> components)
    {
        if (components.Count == 0)
        {
            throw new StrataException("InvalidRequest", "key must contain at least one component");
        }
        Components = components;
    }

    public static StrataKey Of(params object[] components) => new(components);

    public JsonArray ToJsonArray()
    {
        var arr = new JsonArray();
        foreach (var part in Components)
        {
            arr.Add(SerializeKeyPart(part));
        }
        return arr;
    }

    private static JsonNode? SerializeKeyPart(object part) => part switch
    {
        DateTime dt when dt.Kind == DateTimeKind.Unspecified =>
            throw new StrataException("InvalidArgument", "naive DateTime (DateTimeKind.Unspecified) is not allowed in keys; use DateTimeOffset or UTC DateTime"),
        DateTime dt => new JsonObject { ["$ts"] = ToUnixTimeMicroseconds(new DateTimeOffset(dt.ToUniversalTime())) },
        DateTimeOffset dto => new JsonObject { ["$ts"] = ToUnixTimeMicroseconds(dto) },
        Guid g => new JsonObject { ["$uuid"] = g.ToString("D") },
        byte[] bytes => new JsonObject { ["$bytes"] = "0x" + Convert.ToHexString(bytes).ToLowerInvariant() },
        double d when double.IsNaN(d) =>
            throw new StrataException("InvalidArgument", "NaN is not allowed in tuple keys"),
        ulong u when u > long.MaxValue =>
            throw new StrataException("InvalidArgument", "u64 values exceeding i64::MAX are rejected in tuple keys"),
        _ => JsonValue.Create(part),
    };

    private static long ToUnixTimeMicroseconds(DateTimeOffset dto)
    {
        var ticksSinceEpoch = dto.ToUniversalTime().Ticks - DateTimeOffset.UnixEpoch.Ticks;
        var micros = ticksSinceEpoch / TimeSpan.TicksPerMicrosecond;
        if (ticksSinceEpoch < 0 && ticksSinceEpoch % TimeSpan.TicksPerMicrosecond != 0)
        {
            micros--;
        }
        return micros;
    }

    public static StrataKey FromJsonElement(JsonElement arr)
    {
        if (arr.ValueKind != JsonValueKind.Array || arr.GetArrayLength() == 0)
        {
            return new StrataKey(["<empty>"]);
        }
        var items = new List<object>(arr.GetArrayLength());
        foreach (var el in arr.EnumerateArray())
        {
            items.Add(el.ValueKind switch
            {
                JsonValueKind.String => el.GetString() ?? "",
                JsonValueKind.Number when el.TryGetInt64(out var i) => i,
                JsonValueKind.Number => el.GetDouble(),
                JsonValueKind.True => true,
                JsonValueKind.False => false,
                _ => el.GetRawText(),
            });
        }
        return new StrataKey(items);
    }
}

public readonly record struct DocVersion(ulong Epoch, ulong Position)
{
    public JsonObject ToJsonObject() => new() { ["epoch"] = Epoch, ["position"] = Position };

    public static DocVersion FromJsonElement(JsonElement el) => new(
        el.TryGetProperty("epoch", out var e) ? e.GetUInt64() : 0UL,
        el.TryGetProperty("position", out var p) ? p.GetUInt64() : 0UL);
}

public enum ReadConsistency { Owner, Linearizable, Eventual }
public enum WriteDurability { Replicated, Archived }

public sealed record StrataDocument<T>(
    StrataKey Key,
    T Value,
    DocVersion Version,
    long UpdatedAtMicros,
    long? ExpiresAtMicros);

public sealed record PutOptions
{
    public DocVersion? IfVersion { get; init; }
    public bool IfNotExists { get; init; }
    public string? IdempotencyKey { get; init; }
    public ulong? TtlSeconds { get; init; }
    public TimeSpan? Ttl { get; init; }
    public bool NeverExpire { get; init; }
    public bool ReturnPrevious { get; init; }
    public WriteDurability? Durability { get; init; }

    public ulong? ResolveValidatedTtlSeconds() => TtlValidator.Resolve(Ttl, TtlSeconds);
}

public sealed record PutResult<T>(
    DocVersion Version,
    StrataDocument<T>? Previous,
    bool Deduplicated,
    int Attempts);

public sealed record PatchOp
{
    public required string Op { get; init; }
    public required string Path { get; init; }
    public object? Value { get; init; }
    public long? IntDelta { get; init; }
    public double? FloatDelta { get; init; }
    public string? FromPath { get; init; }

    public static PatchOp Set(string path, object? value) => new() { Op = "set", Path = path, Value = value };
    public static PatchOp Add(string path, object? value) => new() { Op = "add", Path = path, Value = value };
    public static PatchOp Replace(string path, object? value) => new() { Op = "replace", Path = path, Value = value };
    public static PatchOp Remove(string path) => new() { Op = "remove", Path = path };
    public static PatchOp Increment(string path, long delta) => new() { Op = "increment", Path = path, IntDelta = delta };
    public static PatchOp Increment(string path, double delta) => new() { Op = "increment", Path = path, FloatDelta = delta };
    public static PatchOp Move(string fromPath, string toPath) => new() { Op = "move", FromPath = fromPath, Path = toPath };

    public JsonObject ToJsonObject(JsonSerializerOptions options)
    {
        var obj = new JsonObject { ["op"] = Op, ["path"] = Path };
        if (Op is "set" or "add" or "replace")
        {
            obj["value"] = Value is null ? null : JsonSerializer.SerializeToNode(Value, options);
        }
        else if (Op == "increment")
        {
            obj["delta"] = IntDelta.HasValue ? JsonValue.Create(IntDelta.Value) : JsonValue.Create(FloatDelta ?? 0.0);
        }
        else if (Op == "move")
        {
            obj["from_path"] = FromPath ?? "";
        }
        return obj;
    }
}

public sealed record PatchOptions
{
    public string? PreconditionCel { get; init; }
    public DocVersion? IfVersion { get; init; }
    public string? IdempotencyKey { get; init; }
    public ulong? TtlSeconds { get; init; }
    public TimeSpan? Ttl { get; init; }
    public bool NeverExpire { get; init; }
    public bool ReturnDocument { get; init; } = true;
    public WriteDurability? Durability { get; init; }

    public ulong? ResolveValidatedTtlSeconds() => TtlValidator.Resolve(Ttl, TtlSeconds);
}

public sealed record PatchResult<T>(DocVersion Version, StrataDocument<T>? Document, bool Deduplicated, int Attempts);

public sealed record DeleteOptions
{
    public DocVersion? IfVersion { get; init; }
    public string? IdempotencyKey { get; init; }
    public WriteDurability? Durability { get; init; }
}

public sealed record DeleteResult<T>(bool Deleted, DocVersion? Version, StrataDocument<T>? Previous, bool Deduplicated, int Attempts);

public sealed record ScanOptions
{
    public string? FilterCel { get; init; }
    public int Limit { get; init; } = 100;
    public string? PageToken { get; init; }
    public ReadConsistency? Consistency { get; init; }
    public bool IncludeMetrics { get; init; }
    public string? IndexHint { get; init; }
    public bool Reverse { get; init; }
}

public sealed record IndexScanOptions
{
    public bool AllowPartial { get; init; }
    public bool Verify { get; init; } = true;
    public string? FilterCel { get; init; }
    public int Limit { get; init; } = 100;
    public ReadConsistency? Consistency { get; init; }
}

public sealed record QueryMetrics(ulong KeysExamined, ulong DocsReturned, ulong Seeks);

public sealed record QueryRecommendation(string Kind, string Message, string? SuggestedSchema = null);

public sealed record ScanPage<T>(
    IReadOnlyList<StrataDocument<T>> Documents,
    ulong FilterErrors,
    QueryMetrics? Metrics,
    int Attempts,
    string? NextPageToken = null,
    IReadOnlyList<QueryRecommendation>? Recommendations = null);

public sealed record BatchWriteOp(
    string Op,
    StrataKey Key,
    object? Document = null,
    IReadOnlyList<PatchOp>? PatchOps = null,
    DocVersion? IfVersion = null,
    bool IfNotExists = false)
{
    public static BatchWriteOp Put(StrataKey key, object document, DocVersion? ifVersion = null, bool ifNotExists = false) =>
        new("put", key, document, null, ifVersion, ifNotExists);

    public static BatchWriteOp Patch(StrataKey key, IReadOnlyList<PatchOp> ops, DocVersion? ifVersion = null) =>
        new("patch", key, null, ops, ifVersion);

    public static BatchWriteOp Delete(StrataKey key, DocVersion? ifVersion = null) =>
        new("delete", key, null, null, ifVersion);
}

public static class TtlValidator
{
    public static ulong? Resolve(TimeSpan? ttl, ulong? ttlSeconds)
    {
        if (ttl is { } span)
        {
            if (span <= TimeSpan.Zero || span.TotalSeconds < 1.0 || span.Ticks % TimeSpan.TicksPerSecond != 0)
            {
                throw new StrataException("InvalidArgument", $"TTL must be whole seconds >= 1 s (got {span})", "INVALID_TTL");
            }
            return (ulong)span.TotalSeconds;
        }
        if (ttlSeconds == 0)
        {
            throw new StrataException("InvalidArgument", "ttl_seconds must be >= 1", "INVALID_TTL");
        }
        return ttlSeconds;
    }
}
