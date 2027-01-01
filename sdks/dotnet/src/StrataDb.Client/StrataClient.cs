using System.Diagnostics;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization.Metadata;

namespace StrataDb.Client;

public sealed record CallResult(JsonElement Value, int Attempts);

/// <summary>
/// Connect / HTTP-JSON StrataDB .NET client with multi-endpoint routing, <c>Moved</c>/<c>NotOwner</c>
/// redirects, §2 retries &amp; full-jitter backoff, RFC 9562 UUIDv7 idempotency, hardened single-flight
/// OIDC/JWT <see cref="TokenProvider"/> refresh, and generic <c>System.Text.Json</c> serialization.
/// </summary>
public sealed class StrataClient : IDisposable
{
    public const int MaxClientDocBytes = 2 * 1024 * 1024;

    private readonly string _namespace;
    private readonly string _keyspace;
    private readonly int _maxAttempts;
    private readonly TimeSpan _operationTimeout;
    private readonly TimeSpan _attemptTimeout;
    private readonly TimeSpan _writeRetryWindow;
    private readonly bool _validateOnStart;
    private readonly IReadOnlyList<string> _preRegisteredKeyspaces;
    private readonly TokenCache _tokens;
    private readonly StrataRoutingState _routing;
    private readonly HttpClient _http;
    private int _disposed;

    /// <summary><see cref="JsonSerializerOptions"/> used by typed generic APIs.</summary>
    public JsonSerializerOptions SerializerOptions { get; }

    internal string DefaultNamespace => _namespace;
    internal string DefaultKeyspace => _keyspace;

    public StrataClient(StrataClientOptions options)
    {
        _namespace = options.DefaultNamespace;
        _keyspace = options.DefaultKeyspace;
        _maxAttempts = Math.Max(1, options.MaxRetries + 1);
        _operationTimeout = options.OperationTimeout > TimeSpan.Zero ? options.OperationTimeout : TimeSpan.FromSeconds(30);
        _attemptTimeout = options.AttemptTimeout > TimeSpan.Zero ? options.AttemptTimeout : TimeSpan.FromSeconds(5);
        _writeRetryWindow = options.WriteRetryWindow > TimeSpan.Zero ? options.WriteRetryWindow : TimeSpan.FromMinutes(4);
        _validateOnStart = options.ValidateOnStart;
        _preRegisteredKeyspaces = options.PreRegisteredKeyspaces;
        _tokens = new TokenCache(options.BearerToken, options.TokenProvider, options.TokenRefreshAhead);
        _routing = new StrataRoutingState(options.BaseUrl, options.AdditionalEndpoints, options.Zone);
        SerializerOptions = options.SerializerOptions ?? new JsonSerializerOptions(JsonSerializerDefaults.Web);
        _http = new HttpClient(new HttpClientHandler { AllowAutoRedirect = false })
        {
            Timeout = options.Timeout > TimeSpan.Zero ? options.Timeout : TimeSpan.FromSeconds(30),
        };
    }

    public StrataClient(
        string baseUrl,
        string @namespace = "default",
        string keyspace = "default",
        int maxRetries = 3,
        string? bearerToken = null,
        JsonSerializerOptions? serializerOptions = null,
        TokenProvider? tokenProvider = null)
        : this(new StrataClientOptions
        {
            BaseUrl = baseUrl,
            DefaultNamespace = @namespace,
            DefaultKeyspace = keyspace,
            MaxRetries = maxRetries,
            BearerToken = bearerToken,
            TokenProvider = tokenProvider,
            SerializerOptions = serializerOptions,
        })
    {
    }

    /// <summary>Validates pre-registered keyspaces at startup when <c>ValidateOnStart</c> is enabled (<c>EX-06</c>).</summary>
    public async Task StartAsync(CancellationToken ct = default)
    {
        if (!_validateOnStart)
        {
            return;
        }
        foreach (var raw in _preRegisteredKeyspaces)
        {
            var (ns, ks) = ResolveKeyspaceName(raw);
            await DescribeKeyspaceAsync(ns, ks, ct);
        }
    }

    public StrataKeyspace<T> GetKeyspace<T>(
        string? keyspace = null,
        string? @namespace = null,
        JsonSerializerOptions? serializerOptions = null,
        JsonTypeInfo<T>? typeInfo = null) =>
        new(this, @namespace ?? _namespace, keyspace ?? _keyspace, serializerOptions ?? SerializerOptions, typeInfo);

    public Task<StrataDocument<T>?> GetAsync<T>(StrataKey key, ReadConsistency? consistency = null, CancellationToken ct = default) =>
        GetKeyspace<T>().GetAsync(key, consistency, ct);

    public Task<PutResult<T>> PutAsync<T>(StrataKey key, T document, PutOptions? options = null, CancellationToken ct = default) =>
        GetKeyspace<T>().PutAsync(key, document, options, ct);

    public Task<PatchResult<T>> PatchAsync<T>(StrataKey key, IEnumerable<PatchOp> ops, PatchOptions? options = null, CancellationToken ct = default) =>
        GetKeyspace<T>().PatchAsync(key, ops, options, ct);

    public Task<DeleteResult<T>> DeleteAsync<T>(StrataKey key, DeleteOptions? options = null, CancellationToken ct = default) =>
        GetKeyspace<T>().DeleteAsync(key, options, ct);

    public Task<ScanPage<T>> ScanAsync<T>(string pattern, ScanOptions? options = null, CancellationToken ct = default) =>
        GetKeyspace<T>().ScanAsync(pattern, options, ct);

    public Task<CallResult> HealthAsync(CancellationToken ct = default) =>
        PostRpcAsync("/strata.v1.StrataAdmin/Health", new JsonObject(), isWrite: false, ct);

    public async Task<CallResult> GetRoutingAsync(string? @namespace = null, string? keyspace = null, CancellationToken ct = default)
    {
        var ns = @namespace ?? _namespace;
        var ks = keyspace ?? _keyspace;
        var payload = new JsonObject
        {
            ["keyspace"] = new JsonObject { ["namespace"] = ns, ["keyspace"] = ks },
        };
        var res = await PostRpcAsync("/strata.v1.StrataAdmin/GetRouting", payload, isWrite: false, ct);
        _routing.UpdateRoutes($"{ns}/{ks}", res.Value);
        return res;
    }

    public Task<CallResult> DescribeKeyspaceAsync(string? @namespace = null, string? keyspace = null, CancellationToken ct = default)
    {
        var payload = new JsonObject
        {
            ["keyspace"] = new JsonObject
            {
                ["namespace"] = @namespace ?? _namespace,
                ["keyspace"] = keyspace ?? _keyspace,
            },
        };
        return PostRpcAsync("/strata.v1.StrataAdmin/DescribeKeyspace", payload, isWrite: false, ct);
    }

    public Task<CallResult> PutAsync(JsonObject args, CancellationToken ct = default)
    {
        ValidateRawTtl(args);
        var docBytes = Encoding.UTF8.GetByteCount(args["json"]?.ToJsonString() ?? "null");
        if (docBytes > MaxClientDocBytes)
        {
            throw new StrataException("LimitExceeded", $"document size {docBytes} exceeds 2 MiB limit", "DOCUMENT_TOO_LARGE");
        }
        return PostRpcAsync("/strata.v1.StrataData/Put", WithDefaults(args, true), isWrite: true, ct);
    }

    public Task<CallResult> GetAsync(JsonObject args, CancellationToken ct = default) =>
        PostRpcAsync("/strata.v1.StrataData/Get", WithDefaults(args, false), isWrite: false, ct);

    public Task<CallResult> GetManyAsync(JsonObject args, CancellationToken ct = default) =>
        PostRpcAsync("/strata.v1.StrataData/GetMany", WithDefaults(args, false), isWrite: false, ct);

    public Task<CallResult> PatchAsync(JsonObject args, CancellationToken ct = default)
    {
        ValidateRawTtl(args);
        return PostRpcAsync("/strata.v1.StrataData/Patch", WithDefaults(args, true), isWrite: true, ct);
    }

    public Task<CallResult> DeleteAsync(JsonObject args, CancellationToken ct = default) =>
        PostRpcAsync("/strata.v1.StrataData/Delete", WithDefaults(args, true), isWrite: true, ct);

    public Task<CallResult> DeleteRangeAsync(JsonObject args, CancellationToken ct = default) =>
        PostRpcAsync("/strata.v1.StrataData/DeleteRange", WithDefaults(args, false), isWrite: true, ct, idempotent: false);

    public Task<CallResult> BatchAsync(JsonObject args, CancellationToken ct = default)
    {
        if (args["ops"] is JsonArray opsArr)
        {
            foreach (var node in opsArr)
            {
                if (node is JsonObject opObj) ValidateRawTtl(opObj);
            }
        }
        return PostRpcAsync("/strata.v1.StrataData/Batch", WithDefaults(args, true), isWrite: true, ct);
    }

    public Task<CallResult> ScanAsync(JsonObject args, CancellationToken ct = default) =>
        PostRpcAsync("/strata.v1.StrataData/Scan", WithDefaults(args, false), isWrite: false, ct);

    public Task<CallResult> ExplainAsync(JsonObject args, CancellationToken ct = default) =>
        PostRpcAsync("/strata.v1.StrataData/Explain", WithDefaults(args, false), isWrite: false, ct);

    public Task<CallResult> SnapshotAsync(JsonObject args, CancellationToken ct = default) =>
        PostRpcAsync("/strata.v1.StrataData/Snapshot", WithDefaults(args, false), isWrite: false, ct);

    public Task<CallResult> EnsureConsumerAsync(string consumerGroup, string principal = "dotnet-sdk", string? @namespace = null, string? keyspace = null, CancellationToken ct = default)
    {
        var payload = new JsonObject
        {
            ["keyspace"] = new JsonObject { ["namespace"] = @namespace ?? _namespace, ["keyspace"] = keyspace ?? _keyspace },
            ["consumer_group"] = consumerGroup,
            ["principal"] = principal,
        };
        return PostRpcAsync("/strata.v1.StrataAdmin/EnsureConsumer", payload, isWrite: false, ct);
    }

    public Task<CallResult> SubscribeBatchAsync(JsonObject args, CancellationToken ct = default) =>
        PostRpcAsync("/strata.v1.StrataFeed/Subscribe", WithDefaults(args, false), isWrite: false, ct);

    public Task<CallResult> CheckpointAsync(JsonObject args, CancellationToken ct = default) =>
        PostRpcAsync("/strata.v1.StrataFeed/Checkpoint", WithDefaults(args, false), isWrite: false, ct);

    public Task<CallResult> GetCheckpointsAsync(string consumerGroup, string? @namespace = null, string? keyspace = null, CancellationToken ct = default)
    {
        var payload = new JsonObject
        {
            ["keyspace"] = new JsonObject { ["namespace"] = @namespace ?? _namespace, ["keyspace"] = keyspace ?? _keyspace },
            ["consumer_group"] = consumerGroup,
        };
        return PostRpcAsync("/strata.v1.StrataFeed/GetCheckpoints", payload, isWrite: false, ct);
    }

    /// <summary>Checks index queryability via 10 s cached <c>DescribeKeyspace</c> (<c>IX-01</c>..<c>IX-06</c>).</summary>
    public async Task CheckIndexQueryableAsync(string indexName, bool allowPartial = false, string? @namespace = null, string? keyspace = null, CancellationToken ct = default) =>
        _ = await ResolveIndexScopeAsync(indexName, allowPartial, @namespace, keyspace, ct);

    internal async Task<string> ResolveIndexScopeAsync(string indexName, bool allowPartial = false, string? @namespace = null, string? keyspace = null, CancellationToken ct = default)
    {
        var ns = @namespace ?? _namespace;
        var ks = keyspace ?? _keyspace;
        var cacheKey = $"{ns}/{ks}";
        if (!_routing.TryGetCachedSchema(cacheKey, out var spec))
        {
            var res = await DescribeKeyspaceAsync(ns, ks, ct);
            if (res.Value.TryGetProperty("spec", out var specEl) && specEl.ValueKind == JsonValueKind.Object)
            {
                spec = specEl;
                _routing.PutCachedSchema(cacheKey, spec);
            }
            else
            {
                throw new StrataException("IndexNotQueryable", $"index {indexName} missing", "MISSING");
            }
        }
        return StrataRoutingState.ValidateIndexSpec(spec, indexName, allowPartial);
    }

    private static void ValidateRawTtl(JsonObject args)
    {
        if (args.TryGetPropertyValue("ttl_seconds", out var ttlNode) && ttlNode is JsonValue val)
        {
            if (val.TryGetValue<double>(out var d) && (d < 1.0 || Math.Truncate(d) != d || double.IsNaN(d)))
            {
                throw new StrataException("InvalidArgument", $"ttl_seconds must be a whole integer >= 1 (got {d})", "INVALID_TTL");
            }
        }
    }

    private (string Ns, string Ks) ResolveKeyspaceName(string raw)
    {
        var slash = raw.IndexOf('/');
        return slash > 0 ? (raw[..slash], raw[(slash + 1)..]) : (_namespace, raw);
    }

    private JsonObject WithDefaults(JsonObject args, bool addIdempotency)
    {
        var copy = JsonNode.Parse(args.ToJsonString())?.AsObject() ?? new JsonObject();
        if (!copy.ContainsKey("keyspace"))
        {
            copy["keyspace"] = new JsonObject { ["namespace"] = _namespace, ["keyspace"] = _keyspace };
        }
        if (addIdempotency && !copy.ContainsKey("idempotency_key"))
        {
            copy["idempotency_key"] = StrataKeyCodec.GenerateUuidV7();
        }
        return copy;
    }

    internal async Task<CallResult> PostRpcAsync(string path, JsonObject payload, bool isWrite, CancellationToken ct, bool idempotent = true)
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            throw new StrataException("InvalidRequest", "StrataClient has been disposed", "CLIENT_CLOSED");
        }
        var bodyText = payload.ToJsonString();
        var ksKey = ExtractKsKey(payload);
        var partitionId = TryGetStringProperty(payload, "partition_id");
        ReadConsistency? consistency = !isWrite && string.Equals(TryGetStringProperty(payload, "consistency"), "eventual", StringComparison.OrdinalIgnoreCase)
            ? ReadConsistency.Eventual
            : null;
        var endpoint = _routing.SelectEndpoint(ksKey, consistency, partitionId);
        var deadline = isWrite ? (_operationTimeout < _writeRetryWindow ? _operationTimeout : _writeRetryWindow) : _operationTimeout;
        var sw = Stopwatch.StartNew();
        var attempts = 0;
        var immediateRedirects = 0;
        var authRefreshed = false;
        var ambiguousWrite = false;
        string? pendingFreshToken = null;
        var hasPendingFresh = false;
        var lastError = "operation timed out";

        while ((attempts < _maxAttempts || hasPendingFresh) && sw.Elapsed < deadline)
        {
            attempts++;
            string? usedToken;
            if (hasPendingFresh)
            {
                usedToken = pendingFreshToken;
                pendingFreshToken = null;
                hasPendingFresh = false;
            }
            else
            {
                usedToken = await _tokens.GetTokenAsync(forceRefresh: false, ct);
            }

            try
            {
                using var attemptCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                attemptCts.CancelAfter(_attemptTimeout);
                using var req = new HttpRequestMessage(HttpMethod.Post, endpoint + path);
                req.Content = new StringContent(bodyText, Encoding.UTF8, "application/json");
                if (!string.IsNullOrEmpty(usedToken))
                {
                    req.Headers.Authorization = new AuthenticationHeaderValue("Bearer", usedToken);
                }
                using var resp = await _http.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, attemptCts.Token);
                var status = (int)resp.StatusCode;
                var raw = await EndpointPolicy.ReadBoundedResponseAsync(resp, attempts, attemptCts.Token);
                var parsed = TryParseJson(raw);

                if (status == 200)
                {
                    _routing.RecordNodeSuccess(endpoint);
                    if (parsed is null)
                    {
                        throw new StrataException("Deserialization", "HTTP 200 response was not valid JSON", "BAD_JSON", false, attempts);
                    }
                    ValidateNoUnspecifiedEnum(parsed.Value, attempts);
                    if (isWrite)
                    {
                        StrataException.VerifyAchievedDurability(payload["durability"], parsed.Value, attempts);
                    }
                    return new CallResult(parsed.Value, attempts);
                }

                if (status == 401 && _tokens.CanRefresh && !authRefreshed)
                {
                    authRefreshed = true;
                    pendingFreshToken = await _tokens.RefreshIfMatchesAsync(usedToken, ct);
                    hasPendingFresh = true;
                    continue;
                }

                var err = StrataException.FromHttpStatus(status, parsed, attempts);
                if (err.Kind is "Moved" or "NotOwner")
                {
                    lastError = err.Message;
                    var prevEp = endpoint;
                    var cand = _routing.ResolveRedirect(ksKey, partitionId, parsed, err.RedirectEndpoint);
                    if (!string.IsNullOrEmpty(cand) && !string.Equals(cand, prevEp, StringComparison.OrdinalIgnoreCase))
                    {
                        endpoint = cand;
                    }
                    else
                    {
                        if (!string.Equals(path, "/strata.v1.StrataAdmin/GetRouting", StringComparison.Ordinal))
                        {
                            try
                            {
                                var ksObj = payload["keyspace"] as JsonObject;
                                var ns = TryGetStringProperty(ksObj, "namespace") ?? DefaultNamespace;
                                var ks = TryGetStringProperty(ksObj, "keyspace") ?? DefaultKeyspace;
                                await GetRoutingAsync(ns, ks, ct);
                            }
                            catch
                            {
                                // Best-effort refresh; retry loop backs off.
                            }
                        }
                        var refreshed = _routing.SelectEndpoint(ksKey, consistency, partitionId);
                        endpoint = !string.Equals(refreshed, prevEp, StringComparison.OrdinalIgnoreCase)
                            ? refreshed
                            : _routing.SelectFallbackEndpoint(ksKey, partitionId, prevEp);
                    }
                    if (immediateRedirects < StrataRoutingState.MaxImmediateRedirects)
                    {
                        immediateRedirects++;
                    }
                    else
                    {
                        await Task.Delay(StrataRoutingState.ComputeBackoffMs(attempts, err.RetryAfterMs), ct);
                    }
                    continue;
                }

                if (status == 503 && isWrite && !idempotent)
                {
                    throw new StrataException("Unavailable", err.Message, err.Reason, outcomeUnknown: true, attempts: attempts);
                }
                if (status is 429 or 503 && attempts < _maxAttempts)
                {
                    ambiguousWrite |= isWrite;
                    lastError = err.Message;
                    if (_routing.RecordNodeFailure(endpoint))
                    {
                        endpoint = _routing.NextAlternateSeed(endpoint);
                    }
                    await Task.Delay(StrataRoutingState.ComputeBackoffMs(attempts, err.RetryAfterMs), ct);
                    continue;
                }
                throw err;
            }
            catch (StrataException)
            {
                throw;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                ambiguousWrite |= isWrite;
                lastError = ex.Message;
                if (_routing.RecordNodeFailure(endpoint))
                {
                    endpoint = _routing.NextAlternateSeed(endpoint);
                }
                if ((!isWrite || idempotent) && attempts < _maxAttempts && sw.Elapsed < deadline)
                {
                    await Task.Delay(StrataRoutingState.ComputeBackoffMs(attempts, null), ct);
                    continue;
                }
                throw new StrataException("Timeout", lastError, "TIMEOUT", outcomeUnknown: ambiguousWrite, attempts: attempts);
            }
        }
        throw new StrataException("Timeout", lastError, "TIMEOUT", outcomeUnknown: ambiguousWrite, attempts: attempts);
    }

    private static string? TryGetStringProperty(JsonObject? obj, string name) =>
        obj is not null && obj[name] is JsonValue val && val.TryGetValue<string>(out var s) ? s : null;

    private string ExtractKsKey(JsonObject payload)
    {
        if (payload["keyspace"] is JsonObject ksObj)
        {
            var ns = TryGetStringProperty(ksObj, "namespace") ?? _namespace;
            var ks = TryGetStringProperty(ksObj, "keyspace") ?? _keyspace;
            return $"{ns}/{ks}";
        }
        return $"{_namespace}/{_keyspace}";
    }

    private static JsonElement? TryParseJson(string raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            return JsonDocument.Parse("{}").RootElement.Clone();
        }
        try
        {
            return JsonDocument.Parse(raw).RootElement.Clone();
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static void ValidateNoUnspecifiedEnum(JsonElement parsed, int attempts)
    {
        if (parsed.ValueKind == JsonValueKind.Object &&
            parsed.TryGetProperty("mode", out var modeProp) &&
            modeProp.ValueKind == JsonValueKind.String &&
            modeProp.GetString() == "UNSPECIFIED")
        {
            throw new StrataException("Internal", "server returned UNSPECIFIED enum value", "UNSPECIFIED_ENUM", false, attempts);
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _http.Dispose();
            _tokens.Dispose();
        }
    }
}
