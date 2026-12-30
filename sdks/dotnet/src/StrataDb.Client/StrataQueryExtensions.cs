using System.Text.Json.Nodes;

namespace StrataDb.Client;

/// <summary>
/// Time-travel (<c>GetAsOf</c> / <c>History</c>), server-side <c>Aggregate</c> pushdown, and
/// live-query <c>Watch</c> extensions for <see cref="StrataClient"/>.
/// </summary>
public static class StrataQueryExtensions
{
    public static Task<CallResult> GetAsOfAsync(
        this StrataClient client,
        JsonArray key,
        long asOfMicros,
        string? consistency = null,
        string? keyspace = null,
        string? @namespace = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(key);
        var payload = new JsonObject
        {
            ["keyspace"] = KsRef(client, @namespace, keyspace),
            ["key"] = JsonNode.Parse(key.ToJsonString())?.AsArray() ?? new JsonArray(),
            ["as_of_micros"] = asOfMicros,
        };
        if (!string.IsNullOrWhiteSpace(consistency))
        {
            payload["consistency"] = consistency;
        }
        return client.PostRpcAsync("/strata.v1.StrataData/Get", payload, isWrite: false, ct);
    }

    public static Task<CallResult> HistoryAsync(
        this StrataClient client,
        JsonArray key,
        long? asOfMicros = null,
        long? sinceMicros = null,
        uint limit = 100,
        bool reverse = false,
        string? keyspace = null,
        string? @namespace = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(key);
        var payload = new JsonObject
        {
            ["keyspace"] = KsRef(client, @namespace, keyspace),
            ["key"] = JsonNode.Parse(key.ToJsonString())?.AsArray() ?? new JsonArray(),
            ["limit"] = limit,
            ["reverse"] = reverse,
        };
        if (asOfMicros is { } asOf)
        {
            payload["as_of_micros"] = asOf;
        }
        if (sinceMicros is { } since)
        {
            payload["since_micros"] = since;
        }
        return client.PostRpcAsync("/strata.v1.StrataData/History", payload, isWrite: false, ct);
    }

    public static Task<CallResult> AggregateAsync(
        this StrataClient client,
        JsonArray pattern,
        JsonArray metrics,
        IEnumerable<string>? groupBy = null,
        string? filterCel = null,
        string? consistency = null,
        bool includeMetrics = false,
        string? keyspace = null,
        string? @namespace = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(pattern);
        ArgumentNullException.ThrowIfNull(metrics);
        var payload = new JsonObject
        {
            ["keyspace"] = KsRef(client, @namespace, keyspace),
            ["pattern"] = JsonNode.Parse(pattern.ToJsonString())?.AsArray() ?? new JsonArray(),
            ["metrics"] = JsonNode.Parse(metrics.ToJsonString())?.AsArray() ?? new JsonArray(),
            ["include_metrics"] = includeMetrics,
        };
        if (groupBy is not null)
        {
            var groups = new JsonArray();
            foreach (var g in groupBy)
            {
                groups.Add(g);
            }
            payload["group_by"] = groups;
        }
        if (!string.IsNullOrWhiteSpace(filterCel))
        {
            payload["filter_cel"] = filterCel;
        }
        if (!string.IsNullOrWhiteSpace(consistency))
        {
            payload["consistency"] = consistency;
        }
        return client.PostRpcAsync("/strata.v1.StrataData/Aggregate", payload, isWrite: false, ct);
    }

    public static Task<CallResult> WatchBatchAsync(
        this StrataClient client,
        JsonArray pattern,
        string? filterCel = null,
        bool includeInitial = false,
        string? partitionId = null,
        uint maxItems = 100,
        uint waitMs = 200,
        string? keyspace = null,
        string? @namespace = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(pattern);
        var payload = new JsonObject
        {
            ["keyspace"] = KsRef(client, @namespace, keyspace),
            ["pattern"] = JsonNode.Parse(pattern.ToJsonString())?.AsArray() ?? new JsonArray(),
            ["include_initial"] = includeInitial,
            ["max_items"] = maxItems,
            ["wait_ms"] = waitMs,
        };
        if (!string.IsNullOrWhiteSpace(filterCel))
        {
            payload["filter_cel"] = filterCel;
        }
        if (!string.IsNullOrWhiteSpace(partitionId))
        {
            payload["partition_id"] = partitionId;
        }
        return client.PostRpcAsync("/strata.v1.StrataFeed/Watch", payload, isWrite: false, ct);
    }

    private static JsonObject KsRef(StrataClient client, string? @namespace, string? keyspace) =>
        new()
        {
            ["namespace"] = @namespace ?? client.DefaultNamespace,
            ["keyspace"] = keyspace ?? client.DefaultKeyspace,
        };
}
