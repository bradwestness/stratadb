using System.Text.Json;
using System.Text.Json.Nodes;

namespace StrataDb.Client;

/// <summary>Configuration options for <see cref="StrataClient"/>.</summary>
public sealed record StrataClientOptions
{
    public required string BaseUrl { get; init; }
    public string DefaultNamespace { get; init; } = "default";
    public string DefaultKeyspace { get; init; } = "default";
    public int MaxRetries { get; init; } = 3;
    public TimeSpan Timeout { get; init; } = TimeSpan.FromSeconds(10);
    public string? BearerToken { get; init; }
    public TokenProvider? TokenProvider { get; init; }
    public TimeSpan TokenRefreshAhead { get; init; } = TimeSpan.FromSeconds(60);
    public JsonSerializerOptions? SerializerOptions { get; init; }
}

/// <summary>Typed hierarchical document key tuple.</summary>
public sealed class StrataKey
{
    public IReadOnlyList<object> Components { get; }

    public StrataKey(IReadOnlyList<object> components)
    {
        if (components.Count == 0)
        {
            throw new StrataException("InvalidArgument", "key must contain at least one component");
        }
        Components = components;
    }

    public static StrataKey Of(params object[] components) => new(components);

    public JsonArray ToJsonArray()
    {
        var arr = new JsonArray();
        foreach (var part in Components)
        {
            arr.Add(JsonValue.Create(part));
        }
        return arr;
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
    public JsonObject ToJsonObject() => new()
    {
        ["epoch"] = Epoch,
        ["position"] = Position,
    };

    public static DocVersion FromJsonElement(JsonElement el) => new(
        el.TryGetProperty("epoch", out var e) ? e.GetUInt64() : 0UL,
        el.TryGetProperty("position", out var p) ? p.GetUInt64() : 0UL);
}

public enum ReadConsistency
{
    Owner,
    Linearizable,
    Eventual,
}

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
    public bool NeverExpire { get; init; }
    public bool ReturnPrevious { get; init; }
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

    public static PatchOp Set(string path, object? value) =>
        new() { Op = "set", Path = path, Value = value };

    public static PatchOp Add(string path, object? value) =>
        new() { Op = "add", Path = path, Value = value };

    public static PatchOp Replace(string path, object? value) =>
        new() { Op = "replace", Path = path, Value = value };

    public static PatchOp Remove(string path) =>
        new() { Op = "remove", Path = path };

    public static PatchOp Increment(string path, long delta) =>
        new() { Op = "increment", Path = path, IntDelta = delta };

    public static PatchOp Increment(string path, double delta) =>
        new() { Op = "increment", Path = path, FloatDelta = delta };

    public static PatchOp Move(string fromPath, string toPath) =>
        new() { Op = "move", FromPath = fromPath, Path = toPath };

    public JsonObject ToJsonObject(JsonSerializerOptions options)
    {
        var obj = new JsonObject
        {
            ["op"] = Op,
            ["path"] = Path,
        };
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
    public bool NeverExpire { get; init; }
    public bool ReturnDocument { get; init; } = true;
}

public sealed record PatchResult<T>(
    DocVersion Version,
    StrataDocument<T>? Document,
    bool Deduplicated,
    int Attempts);

public sealed record DeleteOptions
{
    public DocVersion? IfVersion { get; init; }
    public string? IdempotencyKey { get; init; }
}

public sealed record DeleteResult<T>(
    bool Deleted,
    DocVersion? Version,
    StrataDocument<T>? Previous,
    bool Deduplicated,
    int Attempts);

public sealed record ScanOptions
{
    public string? FilterCel { get; init; }
    public int Limit { get; init; } = 100;
    public ReadConsistency? Consistency { get; init; }
    public bool IncludeMetrics { get; init; }
    public string? IndexHint { get; init; }
    public bool Reverse { get; init; }
}

public sealed record QueryMetrics(ulong KeysExamined, ulong DocsReturned, ulong Seeks);

public sealed record ScanPage<T>(
    IReadOnlyList<StrataDocument<T>> Documents,
    ulong FilterErrors,
    QueryMetrics? Metrics,
    int Attempts);
