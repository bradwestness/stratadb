using System.Collections.Concurrent;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace StrataDb.Client;

/// <summary>Cached partition routing descriptor returned by <c>StrataAdmin/GetRouting</c>.</summary>
public sealed record PartitionRoute(
    string PartitionId,
    string StartKeyHex,
    string EndKeyHex,
    string OwnerAddr,
    IReadOnlyList<string> ReplicaAddrs,
    string OwnerZone = "",
    IReadOnlyList<string>? ReplicaZones = null);

/// <summary>
/// Per-client routing table cache, consecutive node-failure tracker, full-jitter retry backoff,
/// 10 s index schema cache, and local non-mutating <see cref="QueryRecommendation"/> advisor
/// (<c>specs/client-behavior.md</c> §1, §2, §4).
/// </summary>
internal sealed class StrataRoutingState
{
    public const int MaxImmediateRedirects = 3;
    public const int NodeFailuresBeforeRefresh = 2;
    public static readonly TimeSpan IndexSchemaCacheTtl = TimeSpan.FromSeconds(10);

    private readonly IReadOnlyList<string> _seeds;
    private readonly string? _zone;
    private readonly ConcurrentDictionary<string, IReadOnlyList<PartitionRoute>> _routes = new();
    private readonly ConcurrentDictionary<string, int> _nodeFailures = new();
    private readonly ConcurrentDictionary<string, (DateTimeOffset FetchedAt, JsonElement Spec)> _schemaCache = new();
    private int _seedIndex;

    public StrataRoutingState(string primaryUrl, IReadOnlyList<string> additional, string? zone = null)
    {
        var list = new List<string> { NormalizeUrl(primaryUrl) };
        foreach (var ep in additional)
        {
            var norm = NormalizeUrl(ep);
            if (!string.IsNullOrEmpty(norm) && !list.Contains(norm, StringComparer.OrdinalIgnoreCase))
            {
                list.Add(norm);
            }
        }
        _seeds = list;
        _zone = string.IsNullOrWhiteSpace(zone) ? null : zone.Trim();
    }

    public string PrimaryEndpoint => _seeds[0];

    public string NextAlternateSeed(string current)
    {
        if (_seeds.Count <= 1)
        {
            return _seeds[0];
        }
        var norm = NormalizeUrl(current);
        for (var i = 0; i < _seeds.Count; i++)
        {
            var idx = (Interlocked.Increment(ref _seedIndex) & int.MaxValue) % _seeds.Count;
            if (!string.Equals(_seeds[idx], norm, StringComparison.OrdinalIgnoreCase))
            {
                return _seeds[idx];
            }
        }
        return _seeds[0];
    }

    public void UpdateRoutes(string ksKey, JsonElement routingResponse)
    {
        if (!routingResponse.TryGetProperty("partitions", out var parts) || parts.ValueKind != JsonValueKind.Array)
        {
            return;
        }
        var parsed = new List<PartitionRoute>();
        foreach (var p in parts.EnumerateArray())
        {
            if (p.TryGetProperty("sealed", out var sealedEl) && sealedEl.ValueKind == JsonValueKind.True)
            {
                continue;
            }
            var pid = p.TryGetProperty("partition_id", out var idEl) ? idEl.GetString() ?? "" : "";
            var startHex = p.TryGetProperty("start_key", out var skEl) ? skEl.GetString() ?? "" : "";
            var endHex = p.TryGetProperty("end_key", out var ekEl) ? ekEl.GetString() ?? "" : "";
            var owner = p.TryGetProperty("owner_addr", out var owEl) ? owEl.GetString() ?? "" : "";
            var ownerZone = p.TryGetProperty("owner_zone", out var ozEl) ? ozEl.GetString() ?? "" : "";
            var rawReplicas = new List<string>();
            if (p.TryGetProperty("replica_addrs", out var repEl) && repEl.ValueKind == JsonValueKind.Array)
            {
                foreach (var r in repEl.EnumerateArray())
                {
                    rawReplicas.Add(r.ValueKind == JsonValueKind.String ? r.GetString() ?? "" : "");
                }
            }
            var rawZones = new List<string>();
            if (p.TryGetProperty("replica_zones", out var rzEl) && rzEl.ValueKind == JsonValueKind.Array)
            {
                foreach (var z in rzEl.EnumerateArray())
                {
                    rawZones.Add(z.ValueKind == JsonValueKind.String ? z.GetString() ?? "" : "");
                }
            }
            var replicas = new List<string>();
            var replicaZones = new List<string>();
            for (var i = 0; i < rawReplicas.Count; i++)
            {
                if (!string.IsNullOrWhiteSpace(rawReplicas[i]) && IsHttpEndpoint(rawReplicas[i]))
                {
                    replicas.Add(NormalizeUrl(rawReplicas[i]));
                    replicaZones.Add(i < rawZones.Count ? rawZones[i] : "");
                }
            }
            var ownerAddr = IsHttpEndpoint(owner) ? NormalizeUrl(owner) : "";
            if (!string.IsNullOrEmpty(ownerAddr) || replicas.Count > 0)
            {
                parsed.Add(new PartitionRoute(pid, startHex, endHex, ownerAddr, replicas, ownerZone, replicaZones));
            }
        }
        if (parsed.Count > 0)
        {
            _routes[ksKey] = parsed;
        }
    }

    public string SelectEndpoint(string ksKey, ReadConsistency? consistency, string? partitionId = null)
    {
        if (_routes.TryGetValue(ksKey, out var parts) && parts.Count > 0)
        {
            var chosen = !string.IsNullOrEmpty(partitionId)
                ? parts.FirstOrDefault(p => string.Equals(p.PartitionId, partitionId, StringComparison.Ordinal)) ?? parts[0]
                : parts[0];
            if (consistency == ReadConsistency.Eventual)
            {
                if (!string.IsNullOrEmpty(_zone))
                {
                    for (var i = 0; i < chosen.ReplicaAddrs.Count; i++)
                    {
                        var rZone = chosen.ReplicaZones is not null && i < chosen.ReplicaZones.Count ? chosen.ReplicaZones[i] : "";
                        if (string.Equals(rZone, _zone, StringComparison.Ordinal) && !string.IsNullOrEmpty(chosen.ReplicaAddrs[i]))
                        {
                            return chosen.ReplicaAddrs[i];
                        }
                    }
                    if (string.Equals(chosen.OwnerZone, _zone, StringComparison.Ordinal) && !string.IsNullOrEmpty(chosen.OwnerAddr))
                    {
                        return chosen.OwnerAddr;
                    }
                }
                if (chosen.ReplicaAddrs.Count > 0)
                {
                    return chosen.ReplicaAddrs[0];
                }
            }
            if (!string.IsNullOrEmpty(chosen.OwnerAddr))
            {
                return chosen.OwnerAddr;
            }
        }
        return _seeds[0];
    }

    public string SelectFallbackEndpoint(string ksKey, string? partitionId, string prevEndpoint)
    {
        var owner = SelectEndpoint(ksKey, null, partitionId);
        if (!string.Equals(owner, prevEndpoint, StringComparison.OrdinalIgnoreCase))
        {
            return owner;
        }
        if (_routes.TryGetValue(ksKey, out var parts))
        {
            foreach (var p in parts)
            {
                if (!string.IsNullOrEmpty(p.OwnerAddr)
                    && !string.Equals(p.OwnerAddr, prevEndpoint, StringComparison.OrdinalIgnoreCase))
                {
                    return p.OwnerAddr;
                }
            }
        }
        return NextAlternateSeed(prevEndpoint);
    }

    public string? ResolveRedirect(string ksKey, string? partitionId, JsonElement? parsed, string? fallback)
    {
        if (parsed is { ValueKind: JsonValueKind.Object } root)
        {
            if (root.TryGetProperty("moved", out var moved) && moved.ValueKind == JsonValueKind.Object)
            {
                UpdateRoutes(ksKey, moved);
            }
            if (!string.IsNullOrEmpty(fallback) && IsHttpEndpoint(fallback))
            {
                return NormalizeUrl(fallback);
            }
            if (root.TryGetProperty("not_owner", out var no) && no.ValueKind == JsonValueKind.Object)
            {
                if (no.TryGetProperty("owner_node", out var on) && on.ValueKind == JsonValueKind.String
                    && on.GetString() is { } ownerStr && IsHttpEndpoint(ownerStr))
                {
                    return NormalizeUrl(ownerStr);
                }
                if (no.TryGetProperty("replica_hints", out var hints) && hints.ValueKind == JsonValueKind.Array)
                {
                    foreach (var h in hints.EnumerateArray())
                    {
                        if (h.ValueKind == JsonValueKind.String && h.GetString() is { } hs && IsHttpEndpoint(hs))
                        {
                            return NormalizeUrl(hs);
                        }
                    }
                }
            }
        }
        else if (!string.IsNullOrEmpty(fallback) && IsHttpEndpoint(fallback))
        {
            return NormalizeUrl(fallback);
        }
        return SelectEndpoint(ksKey, null, partitionId);
    }

    private static bool IsHttpEndpoint(string url) =>
        url.StartsWith("http://", StringComparison.OrdinalIgnoreCase)
        || url.StartsWith("https://", StringComparison.OrdinalIgnoreCase);

    public bool RecordNodeFailure(string endpoint)
    {
        var count = _nodeFailures.AddOrUpdate(NormalizeUrl(endpoint), 1, (_, c) => c + 1);
        return count >= NodeFailuresBeforeRefresh;
    }

    public void RecordNodeSuccess(string endpoint) => _nodeFailures.TryRemove(NormalizeUrl(endpoint), out _);

    public bool TryGetCachedSchema(string ksKey, out JsonElement spec)
    {
        if (_schemaCache.TryGetValue(ksKey, out var entry) &&
            DateTimeOffset.UtcNow - entry.FetchedAt < IndexSchemaCacheTtl)
        {
            spec = entry.Spec;
            return true;
        }
        spec = default;
        return false;
    }

    public void PutCachedSchema(string ksKey, JsonElement spec) =>
        _schemaCache[ksKey] = (DateTimeOffset.UtcNow, spec.Clone());

    public static int ComputeBackoffMs(int attempt, int? retryAfterMs)
    {
        if (retryAfterMs is { } hint && hint > 0)
        {
            var jitter = Random.Shared.Next(0, Math.Max(1, hint / 5));
            return hint + jitter;
        }
        var exp = Math.Min(attempt, 6);
        var cap = Math.Min(50 * (1 << exp), 2000);
        return cap <= 50 ? 50 : Random.Shared.Next(50, cap + 1);
    }

    public static IReadOnlyList<QueryRecommendation> AnalyzeQuery(QueryMetrics? metrics, string? filterCel)
    {
        var recs = new List<QueryRecommendation>();
        if (!string.IsNullOrWhiteSpace(filterCel) && filterCel.Contains("key[", StringComparison.Ordinal))
        {
            recs.Add(new QueryRecommendation(
                "KeyPatternRewrite",
                "Move key[i] filter predicates into the Scan KeyPattern to avoid scanning unneeded keys."));
        }
        if (metrics is not null && metrics.KeysExamined > 0)
        {
            var returned = Math.Max(1UL, metrics.DocsReturned);
            var wasteRatio = (double)metrics.KeysExamined / returned;
            if (wasteRatio > 20.0 && !string.IsNullOrWhiteSpace(filterCel))
            {
                recs.Add(new QueryRecommendation(
                    "PotentialIndex",
                    $"Scan examined {metrics.KeysExamined} keys for {metrics.DocsReturned} returned docs (waste ratio {wasteRatio:F1}x); consider adding a secondary index for filter `{filterCel}`."));
            }
        }
        return recs;
    }

    public static string NormalizeUrl(string raw)
    {
        var trimmed = raw.Trim().TrimEnd('/');
        if (string.IsNullOrEmpty(trimmed))
        {
            return "";
        }
        return trimmed.StartsWith("http://", StringComparison.OrdinalIgnoreCase) ||
               trimmed.StartsWith("https://", StringComparison.OrdinalIgnoreCase)
            ? trimmed
            : "http://" + trimmed;
    }

    internal static string ValidateIndexSpec(JsonElement spec, string indexName, bool allowPartial)
    {
        if (!spec.TryGetProperty("indexes", out var idxs) || idxs.ValueKind != JsonValueKind.Array)
        {
            throw new StrataException("IndexNotQueryable", $"index {indexName} not found", "MISSING");
        }
        foreach (var idx in idxs.EnumerateArray())
        {
            if (idx.TryGetProperty("name", out var nameEl) && nameEl.GetString() == indexName)
            {
                var state = idx.TryGetProperty("state", out var stEl) && stEl.TryGetInt32(out var s) ? s : 0;
                if (state == 2 || (state == 1 && allowPartial))
                {
                    if (idx.TryGetProperty("scope", out var scEl))
                    {
                        if (scEl.ValueKind == JsonValueKind.Number && scEl.TryGetInt32(out var sc) && sc == 1)
                        {
                            return "local";
                        }
                        if (scEl.ValueKind == JsonValueKind.String &&
                            string.Equals(scEl.GetString(), "local", StringComparison.OrdinalIgnoreCase))
                        {
                            return "local";
                        }
                    }
                    return "global";
                }
                var label = state switch { 1 => "BUILDING", 3 => "DROPPING", _ => "UNKNOWN" };
                throw new StrataException("IndexNotQueryable", $"index {indexName} is {label}", label);
            }
        }
        throw new StrataException("IndexNotQueryable", $"index {indexName} not found", "MISSING");
    }

    internal static bool IsInternalIndexEntry(JsonElement docEl)
    {
        if (docEl.TryGetProperty("encoded_key", out var enc) && enc.ValueKind == JsonValueKind.String)
        {
            var raw = enc.GetString() ?? "";
            if (raw.StartsWith("fe", StringComparison.OrdinalIgnoreCase) ||
                (raw.Length >= 10 && raw.AsSpan(8, 2).Equals("fe", StringComparison.OrdinalIgnoreCase)))
            {
                return true;
            }
        }
        if (docEl.TryGetProperty("key", out var keyEl) &&
            keyEl.ValueKind == JsonValueKind.Array &&
            keyEl.GetArrayLength() > 0 &&
            keyEl[0].ValueKind == JsonValueKind.String)
        {
            return (keyEl[0].GetString() ?? "").StartsWith("\u0001idx:", StringComparison.Ordinal);
        }
        return false;
    }

    internal static (ulong? Epoch, ulong Position)? ExtractExpectedSourceVersion(JsonElement body)
    {
        if (body.ValueKind != JsonValueKind.Object) return null;
        if (body.TryGetProperty("sourcePosition", out var spEl) && spEl.TryGetUInt64(out var sp))
        {
            ulong? ep = body.TryGetProperty("sourceEpoch", out var seEl) && seEl.TryGetUInt64(out var se) ? se : null;
            return (ep, sp);
        }
        if (body.TryGetProperty("sourceVersion", out var svEl) && svEl.TryGetUInt64(out var sv))
        {
            return (null, sv);
        }
        if (body.TryGetProperty("source_version", out var objEl) &&
            objEl.ValueKind == JsonValueKind.Object &&
            objEl.TryGetProperty("position", out var posEl) &&
            posEl.TryGetUInt64(out var pos))
        {
            ulong? ep = objEl.TryGetProperty("epoch", out var epEl) && epEl.TryGetUInt64(out var e) ? e : null;
            return (ep, pos);
        }
        return null;
    }

    internal static (JsonArray Keys, List<(ulong? Epoch, ulong Position)?> Expected) CollectIndexCandidates(JsonElement rawScanValue)
    {
        var keys = new JsonArray();
        var expected = new List<(ulong? Epoch, ulong Position)?>();
        if (!rawScanValue.TryGetProperty("documents", out var rawDocs) || rawDocs.ValueKind != JsonValueKind.Array)
        {
            return (keys, expected);
        }
        foreach (var docEl in rawDocs.EnumerateArray())
        {
            if (IsInternalIndexEntry(docEl)) continue;
            var body = docEl.TryGetProperty("json", out var j) && j.ValueKind == JsonValueKind.Object ? j : default;
            if (body.ValueKind == JsonValueKind.Object && body.TryGetProperty("dead", out var deadEl) && deadEl.ValueKind == JsonValueKind.True) continue;
            if (body.ValueKind == JsonValueKind.Object &&
                ((body.TryGetProperty("source_key_hex", out var skh) && skh.ValueKind == JsonValueKind.String && !string.IsNullOrEmpty(skh.GetString())) ||
                 (body.TryGetProperty("sourceKeyHex", out skh) && skh.ValueKind == JsonValueKind.String && !string.IsNullOrEmpty(skh.GetString()))))
            {
                keys.Add(new JsonObject { ["$encoded_key"] = skh.GetString() });
            }
            else if (body.ValueKind == JsonValueKind.Object && body.TryGetProperty("sourceKey", out var sk) && sk.ValueKind == JsonValueKind.Array)
            {
                keys.Add(JsonNode.Parse(sk.GetRawText()));
            }
            else if (docEl.TryGetProperty("key", out var fk) && fk.ValueKind == JsonValueKind.Array && fk.GetArrayLength() > 0)
            {
                var last = fk[fk.GetArrayLength() - 1];
                if (last.ValueKind == JsonValueKind.String && (last.GetString() ?? "").StartsWith("0x", StringComparison.OrdinalIgnoreCase))
                {
                    keys.Add(new JsonObject { ["$encoded_key"] = last.GetString()![2..] });
                }
                else
                {
                    keys.Add(JsonNode.Parse(fk.GetRawText()));
                }
            }
            else
            {
                continue;
            }
            expected.Add(ExtractExpectedSourceVersion(body));
        }
        return (keys, expected);
    }

    internal static JsonNode? PatternElementToJsonNode(PatternElement el)
    {
        if (el.IsAny || el.Element is not { } elem) return JsonValue.Create("*");
        return elem.Type switch
        {
            "bytes" => new JsonObject { ["$bytes"] = Convert.ToHexString(elem.BytesValue ?? []).ToLowerInvariant() },
            "uuid" => new JsonObject { ["$uuid"] = elem.UuidValue.ToString() },
            "int64" => JsonValue.Create(elem.Int64Value),
            "uint64" => JsonValue.Create(elem.Uint64Value),
            "float64" => JsonValue.Create(elem.Float64Value),
            "bool" => JsonValue.Create(elem.BoolValue),
            "timestamp" => new JsonObject { ["$ts"] = elem.Int64Value },
            _ => JsonValue.Create(elem.StrValue ?? "*"),
        };
    }
}
