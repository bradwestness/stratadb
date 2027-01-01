using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization.Metadata;

namespace StrataDb.Client;

/// <summary>
/// Strongly-typed handle to a StrataDB keyspace supporting <see cref="JsonSerializerOptions"/>
/// and NativeAOT-friendly <see cref="JsonTypeInfo{T}"/> serialization.
/// </summary>
public sealed class StrataKeyspace<T>
{
    private readonly StrataClient _client;
    private readonly string _namespace;
    private readonly string _keyspace;
    private readonly JsonSerializerOptions _serializerOptions;
    private readonly JsonTypeInfo<T>? _typeInfo;

    internal StrataKeyspace(
        StrataClient client,
        string @namespace,
        string keyspace,
        JsonSerializerOptions serializerOptions,
        JsonTypeInfo<T>? typeInfo)
    {
        _client = client;
        _namespace = @namespace;
        _keyspace = keyspace;
        _serializerOptions = serializerOptions;
        _typeInfo = typeInfo;
    }

    public string Namespace => _namespace;
    public string Keyspace => _keyspace;

    public async Task<StrataDocument<T>?> GetAsync(
        StrataKey key,
        ReadConsistency? consistency = null,
        CancellationToken ct = default)
    {
        var req = BaseRequest();
        req["key"] = key.ToJsonArray();
        ApplyConsistency(req, consistency);
        var res = await _client.GetAsync(req, ct);
        return ParseOptionalDocument(res.Value, "document");
    }

    public async Task<IReadOnlyList<StrataDocument<T>?>> GetManyAsync(
        IEnumerable<StrataKey> keys,
        string? filterCel = null,
        ReadConsistency? consistency = null,
        CancellationToken ct = default)
    {
        var keyList = keys.ToList();
        var req = BaseRequest();
        var keyArr = new JsonArray();
        foreach (var k in keyList)
        {
            keyArr.Add(k.ToJsonArray());
        }
        req["keys"] = keyArr;
        if (!string.IsNullOrEmpty(filterCel))
        {
            req["filter_cel"] = filterCel;
        }
        ApplyConsistency(req, consistency);

        var res = await _client.GetManyAsync(req, ct);
        var results = new StrataDocument<T>?[keyList.Count];
        if (res.Value.TryGetProperty("items", out var items) && items.ValueKind == JsonValueKind.Array)
        {
            var fallbackIndex = 0;
            foreach (var item in items.EnumerateArray())
            {
                var idx = item.TryGetProperty("request_index", out var ri) ? ri.GetInt32() : fallbackIndex;
                fallbackIndex++;
                if (idx >= 0 && idx < results.Length)
                {
                    results[idx] = ParseOptionalDocument(item, "document");
                }
            }
        }
        return results;
    }

    public async Task<PutResult<T>> PutAsync(
        StrataKey key,
        T document,
        PutOptions? options = null,
        CancellationToken ct = default)
    {
        var opts = options ?? new PutOptions();
        var req = BaseRequest();
        req["key"] = key.ToJsonArray();
        req["json"] = SerializeDocument(document);
        if (opts.IfVersion is { } ver) req["if_version"] = ver.ToJsonObject();
        if (opts.IfNotExists) req["if_not_exists"] = true;
        if (!string.IsNullOrEmpty(opts.IdempotencyKey)) req["idempotency_key"] = opts.IdempotencyKey;
        if (opts.ResolveValidatedTtlSeconds() is { } ttlVal) req["ttl_seconds"] = ttlVal;
        if (opts.Durability is { } dur) req["durability"] = dur == WriteDurability.Archived ? "archived" : "replicated";
        if (opts.NeverExpire) req["never_expire"] = true;
        if (opts.ReturnPrevious) req["return_previous"] = true;

        var res = await _client.PutAsync(req, ct);
        var version = ParseVersion(res.Value);
        var prev = ParseOptionalDocument(res.Value, "previous");
        var dedup = res.Value.TryGetProperty("deduplicated", out var d) && d.ValueKind == JsonValueKind.True;
        return new PutResult<T>(version, prev, dedup, res.Attempts);
    }

    public async Task<PatchResult<T>> PatchAsync(
        StrataKey key,
        IEnumerable<PatchOp> ops,
        PatchOptions? options = null,
        CancellationToken ct = default)
    {
        var opts = options ?? new PatchOptions();
        var req = BaseRequest();
        req["key"] = key.ToJsonArray();
        var opsArr = new JsonArray();
        foreach (var op in ops)
        {
            opsArr.Add(op.ToJsonObject(_serializerOptions));
        }
        req["ops"] = opsArr;
        if (!string.IsNullOrEmpty(opts.PreconditionCel))
        {
            req["precondition_cel"] = opts.PreconditionCel;
        }
        if (opts.IfVersion is { } ver)
        {
            req["if_version"] = ver.ToJsonObject();
        }
        if (!string.IsNullOrEmpty(opts.IdempotencyKey))
        {
            req["idempotency_key"] = opts.IdempotencyKey;
        }
        var ttl = opts.ResolveValidatedTtlSeconds();
        if (ttl is { } ttlVal)
        {
            req["ttl_seconds"] = ttlVal;
        }
        if (opts.Durability is { } dur)
        {
            req["durability"] = dur == WriteDurability.Archived ? "archived" : "replicated";
        }
        if (opts.NeverExpire)
        {
            req["never_expire"] = true;
        }
        req["return_document"] = opts.ReturnDocument;

        var res = await _client.PatchAsync(req, ct);
        var version = ParseVersion(res.Value);
        var doc = ParseOptionalDocument(res.Value, "document");
        var dedup = res.Value.TryGetProperty("deduplicated", out var d) && d.ValueKind == JsonValueKind.True;
        return new PatchResult<T>(version, doc, dedup, res.Attempts);
    }

    public async Task<DeleteResult<T>> DeleteAsync(
        StrataKey key,
        DeleteOptions? options = null,
        CancellationToken ct = default)
    {
        var opts = options ?? new DeleteOptions();
        var req = BaseRequest();
        req["key"] = key.ToJsonArray();
        if (opts.IfVersion is { } ver)
        {
            req["if_version"] = ver.ToJsonObject();
        }
        if (!string.IsNullOrEmpty(opts.IdempotencyKey))
        {
            req["idempotency_key"] = opts.IdempotencyKey;
        }
        if (opts.Durability is { } dur)
        {
            req["durability"] = dur == WriteDurability.Archived ? "archived" : "replicated";
        }

        var res = await _client.DeleteAsync(req, ct);
        var deleted = res.Value.TryGetProperty("deleted", out var del) && del.ValueKind == JsonValueKind.True;
        DocVersion? verOut = res.Value.TryGetProperty("version", out var v) && v.ValueKind == JsonValueKind.Object
            ? DocVersion.FromJsonElement(v)
            : null;
        var prev = ParseOptionalDocument(res.Value, "previous");
        var dedup = res.Value.TryGetProperty("deduplicated", out var d) && d.ValueKind == JsonValueKind.True;
        return new DeleteResult<T>(deleted, verOut, prev, dedup, res.Attempts);
    }

    public Task<CallResult> DeleteRangeAsync(
        StrataKey? startKey = null,
        StrataKey? endKey = null,
        uint? maxDeletes = null,
        WriteDurability? durability = null,
        string? startKeyEncoded = null,
        CancellationToken ct = default)
    {
        var req = BaseRequest();
        if (startKey is not null) req["start_key"] = startKey.ToJsonArray();
        if (!string.IsNullOrEmpty(startKeyEncoded)) req["start_key_encoded"] = startKeyEncoded;
        if (endKey is not null) req["end_key"] = endKey.ToJsonArray();
        if (maxDeletes is { } md) req["max_deletes"] = md;
        if (durability is { } dur) req["durability"] = dur == WriteDurability.Archived ? "archived" : "replicated";
        return _client.DeleteRangeAsync(req, ct);
    }

    public Task<ScanPage<T>> ScanAsync(
        string pattern,
        ScanOptions? options = null,
        CancellationToken ct = default)
    {
        var parsed = KeyPatternParser.ParseKeyPattern(pattern);
        var segs = new object[parsed.Count];
        for (var i = 0; i < parsed.Count; i++)
        {
            segs[i] = parsed[i].IsAny ? "*" : (parsed[i].Element?.StrValue ?? "*");
        }
        return ScanAsync(segs, options, ct);
    }

    public async Task<ScanPage<T>> ScanAsync(
        IReadOnlyList<object> pattern,
        ScanOptions? options = null,
        CancellationToken ct = default)
    {
        var opts = options ?? new ScanOptions();
        var req = BaseRequest();
        var patArr = new JsonArray();
        foreach (var seg in pattern)
        {
            patArr.Add(JsonValue.Create(seg));
        }
        req["pattern"] = patArr;
        req["limit"] = opts.Limit;
        if (!string.IsNullOrEmpty(opts.FilterCel))
        {
            req["filter_cel"] = opts.FilterCel;
        }
        ApplyConsistency(req, opts.Consistency);
        if (opts.IncludeMetrics)
        {
            req["include_metrics"] = true;
        }
        if (!string.IsNullOrEmpty(opts.IndexHint))
        {
            req["index_hint"] = opts.IndexHint;
        }
        if (opts.PageToken is { Length: > 0 } pt)
        {
            req["page_token"] = pt;
        }
        if (opts.Reverse)
        {
            req["reverse"] = true;
        }

        var res = await _client.ScanAsync(req, ct);
        var docs = new List<StrataDocument<T>>();
        if (res.Value.TryGetProperty("documents", out var arr) && arr.ValueKind == JsonValueKind.Array)
        {
            foreach (var item in arr.EnumerateArray())
            {
                docs.Add(ParseDocument(item));
            }
        }
        var filterErrors = res.Value.TryGetProperty("filter_errors", out var fe) && fe.ValueKind == JsonValueKind.Number
            ? fe.GetUInt64()
            : 0UL;
        QueryMetrics? metrics = null;
        if (res.Value.TryGetProperty("metrics", out var m) && m.ValueKind == JsonValueKind.Object)
        {
            metrics = new QueryMetrics(
                m.TryGetProperty("keys_examined", out var ke) ? ke.GetUInt64() : 0UL,
                m.TryGetProperty("docs_returned", out var dr) ? dr.GetUInt64() : 0UL,
                m.TryGetProperty("seeks", out var sk) ? sk.GetUInt64() : 0UL);
        }
        var nextToken = res.Value.TryGetProperty("next_page_token", out var npt) && npt.ValueKind == JsonValueKind.String
            ? npt.GetString()
            : null;
        var recs = opts.IncludeMetrics ? StrataRoutingState.AnalyzeQuery(metrics, opts.FilterCel) : null;
        return new ScanPage<T>(docs, filterErrors, metrics, res.Attempts, nextToken, recs);
    }

    public async IAsyncEnumerable<StrataDocument<T>> ScanAllAsync(
        string pattern,
        ScanOptions? options = null,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        var opts = options ?? new ScanOptions();
        string? pageToken = opts.PageToken;
        while (true)
        {
            var page = await ScanAsync(pattern, opts with { PageToken = pageToken }, ct);
            foreach (var doc in page.Documents)
            {
                ct.ThrowIfCancellationRequested();
                yield return doc;
            }
            if (string.IsNullOrEmpty(page.NextPageToken))
            {
                break;
            }
            pageToken = page.NextPageToken;
        }
    }

    /// <summary>Executes an atomic transaction-group <c>Batch</c> of puts, patches, and deletes.</summary>
    public async Task<CallResult> BatchAsync(
        IEnumerable<BatchWriteOp> ops,
        string? idempotencyKey = null,
        WriteDurability? durability = null,
        CancellationToken ct = default)
    {
        var req = BaseRequest();
        var arr = new JsonArray();
        foreach (var op in ops)
        {
            var item = new JsonObject { ["op"] = op.Op, ["key"] = op.Key.ToJsonArray() };
            if (op.Op == "put")
            {
                item["json"] = op.Document is null ? null : JsonSerializer.SerializeToNode(op.Document, _serializerOptions);
            }
            if (op.Op == "patch" && op.PatchOps is not null)
            {
                var pArr = new JsonArray();
                foreach (var po in op.PatchOps)
                {
                    pArr.Add(po.ToJsonObject(_serializerOptions));
                }
                item["ops"] = pArr;
            }
            if (op.IfVersion is { } v)
            {
                item["if_version"] = v.ToJsonObject();
            }
            if (op.IfNotExists)
            {
                item["if_not_exists"] = true;
            }
            arr.Add(item);
        }
        req["ops"] = arr;
        if (!string.IsNullOrWhiteSpace(idempotencyKey))
        {
            req["idempotency_key"] = idempotencyKey;
        }
        if (durability is { } d)
        {
            req["durability"] = d == WriteDurability.Archived ? "archived" : "replicated";
        }
        return await _client.BatchAsync(req, ct);
    }

    /// <summary>Executes an indexed scan (<c>Index(name).Scan</c>) with 10 s cached schema check and <c>(sourceEpoch, sourcePosition)</c> verify.</summary>
    public async Task<IReadOnlyList<StrataDocument<T>>> IndexScanAsync(
        string indexName,
        string pattern,
        IndexScanOptions? options = null,
        CancellationToken ct = default)
    {
        var opts = options ?? new IndexScanOptions();
        var scope = await _client.ResolveIndexScopeAsync(indexName, opts.AllowPartial, _namespace, _keyspace, ct);
        if (scope == "local")
        {
            var localPage = await ScanAsync(pattern, new ScanOptions
            {
                Limit = opts.Limit,
                FilterCel = opts.FilterCel,
                Consistency = opts.Consistency,
                IndexHint = indexName,
            }, ct);
            return localPage.Documents;
        }
        var parsedPat = KeyPatternParser.ParseKeyPattern(pattern);
        var patArr = new JsonArray();
        foreach (var seg in parsedPat) patArr.Add(StrataRoutingState.PatternElementToJsonNode(seg));
        var idxReq = new JsonObject
        {
            ["keyspace"] = new JsonObject { ["namespace"] = _namespace, ["keyspace"] = $"{_keyspace}.index.{indexName}" },
            ["pattern"] = patArr,
            ["limit"] = opts.Limit,
        };
        ApplyConsistency(idxReq, opts.Consistency);
        var rawRes = await _client.ScanAsync(idxReq, ct);
        var (keys, expectedVersions) = StrataRoutingState.CollectIndexCandidates(rawRes.Value);
        if (keys.Count == 0) return [];
        var getManyReq = BaseRequest();
        getManyReq["keys"] = keys;
        if (!string.IsNullOrWhiteSpace(opts.FilterCel)) getManyReq["filter_cel"] = opts.FilterCel;
        ApplyConsistency(getManyReq, opts.Consistency);
        var fetched = await _client.GetManyAsync(getManyReq, ct);
        var results = new List<StrataDocument<T>>();
        if (fetched.Value.TryGetProperty("items", out var items) && items.ValueKind == JsonValueKind.Array)
        {
            foreach (var item in items.EnumerateArray())
            {
                var idx = item.TryGetProperty("request_index", out var ri) && ri.TryGetInt32(out var i) ? i : -1;
                if (!item.TryGetProperty("document", out var docEl) || docEl.ValueKind != JsonValueKind.Object) continue;
                var parsed = ParseDocument(docEl);
                if (opts.Verify && idx >= 0 && idx < expectedVersions.Count && expectedVersions[idx] is { } exp &&
                    (parsed.Version.Position != exp.Position || (exp.Epoch is { } ep && parsed.Version.Epoch != ep)))
                {
                    continue;
                }
                results.Add(parsed);
            }
        }
        return results;
    }

    private JsonObject BaseRequest() => new()
    {
        ["keyspace"] = new JsonObject
        {
            ["namespace"] = _namespace,
            ["keyspace"] = _keyspace,
        },
    };

    private static void ApplyConsistency(JsonObject req, ReadConsistency? consistency)
    {
        if (consistency is { } c)
        {
            req["consistency"] = c switch
            {
                ReadConsistency.Linearizable => "linearizable",
                ReadConsistency.Eventual => "eventual",
                _ => "owner",
            };
        }
    }

    private JsonNode? SerializeDocument(T document)
    {
        var raw = _typeInfo is not null
            ? JsonSerializer.Serialize(document, _typeInfo)
            : JsonSerializer.Serialize(document, _serializerOptions);
        return JsonNode.Parse(raw);
    }

    private T DeserializeDocument(JsonElement jsonElement)
    {
        try
        {
            var value = _typeInfo is not null
                ? jsonElement.Deserialize(_typeInfo)
                : jsonElement.Deserialize<T>(_serializerOptions);
            if (value is null)
            {
                throw new StrataException("Deserialization", $"document deserialized to null for {typeof(T).Name}");
            }
            return value;
        }
        catch (JsonException ex)
        {
            throw new StrataException("Deserialization", ex.Message, "JSON_DESERIALIZATION_FAILED");
        }
    }

    private StrataDocument<T>? ParseOptionalDocument(JsonElement parent, string property)
    {
        if (!parent.TryGetProperty(property, out var docEl) || docEl.ValueKind != JsonValueKind.Object)
        {
            return null;
        }
        return ParseDocument(docEl);
    }

    private StrataDocument<T> ParseDocument(JsonElement docEl)
    {
        var key = docEl.TryGetProperty("key", out var k)
            ? StrataKey.FromJsonElement(k)
            : new StrataKey(["<unknown>"]);
        var bodyEl = docEl.TryGetProperty("json", out var j) ? j : docEl;
        var value = DeserializeDocument(bodyEl);
        var version = ParseVersion(docEl);
        var updatedAt = docEl.TryGetProperty("updated_at_micros", out var u) && u.ValueKind == JsonValueKind.Number
            ? u.GetInt64()
            : 0L;
        long? expiresAt = docEl.TryGetProperty("expires_at_micros", out var e) && e.ValueKind == JsonValueKind.Number
            ? e.GetInt64()
            : null;
        return new StrataDocument<T>(key, value, version, updatedAt, expiresAt);
    }

    private static DocVersion ParseVersion(JsonElement el) =>
        el.TryGetProperty("version", out var v) && v.ValueKind == JsonValueKind.Object
            ? DocVersion.FromJsonElement(v)
            : default;
}
