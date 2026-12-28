using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization.Metadata;

namespace StrataDb.Client;

public sealed record CallResult(JsonElement Value, int Attempts);

/// <summary>Connect / HTTP-JSON StrataDB .NET client with retries, RFC 9562 UUIDv7 idempotency, and generic STJ serialization.</summary>
public sealed class StrataClient : IDisposable
{
    public const int MaxClientDocBytes = 2 * 1024 * 1024;

    private readonly string _baseUrl;
    private readonly string _namespace;
    private readonly string _keyspace;
    private readonly int _maxRetries;
    private readonly TokenCache _tokens;
    private readonly HttpClient _http;

    /// <summary><see cref="JsonSerializerOptions"/> used by typed generic APIs.</summary>
    public JsonSerializerOptions SerializerOptions { get; }

    public StrataClient(StrataClientOptions options)
    {
        _baseUrl = options.BaseUrl.TrimEnd('/');
        _namespace = options.DefaultNamespace;
        _keyspace = options.DefaultKeyspace;
        _maxRetries = Math.Max(0, options.MaxRetries);
        _tokens = new TokenCache(options.BearerToken, options.TokenProvider, options.TokenRefreshAhead);
        SerializerOptions = options.SerializerOptions ?? new JsonSerializerOptions(JsonSerializerDefaults.Web);
        _http = new HttpClient { Timeout = options.Timeout };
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

    /// <summary>Returns a strongly-typed <see cref="StrataKeyspace{T}"/> handle.</summary>
    public StrataKeyspace<T> GetKeyspace<T>(
        string? keyspace = null,
        string? @namespace = null,
        JsonSerializerOptions? serializerOptions = null,
        JsonTypeInfo<T>? typeInfo = null) =>
        new(
            this,
            @namespace ?? _namespace,
            keyspace ?? _keyspace,
            serializerOptions ?? SerializerOptions,
            typeInfo);

    public Task<StrataDocument<T>?> GetAsync<T>(
        StrataKey key,
        ReadConsistency? consistency = null,
        CancellationToken ct = default) =>
        GetKeyspace<T>().GetAsync(key, consistency, ct);

    public Task<PutResult<T>> PutAsync<T>(
        StrataKey key,
        T document,
        PutOptions? options = null,
        CancellationToken ct = default) =>
        GetKeyspace<T>().PutAsync(key, document, options, ct);

    public Task<PatchResult<T>> PatchAsync<T>(
        StrataKey key,
        IEnumerable<PatchOp> ops,
        PatchOptions? options = null,
        CancellationToken ct = default) =>
        GetKeyspace<T>().PatchAsync(key, ops, options, ct);

    public Task<DeleteResult<T>> DeleteAsync<T>(
        StrataKey key,
        DeleteOptions? options = null,
        CancellationToken ct = default) =>
        GetKeyspace<T>().DeleteAsync(key, options, ct);

    public Task<ScanPage<T>> ScanAsync<T>(
        string pattern,
        ScanOptions? options = null,
        CancellationToken ct = default) =>
        GetKeyspace<T>().ScanAsync(pattern, options, ct);

    public Task<CallResult> HealthAsync(CancellationToken ct = default) =>
        PostRpcAsync("/strata.v1.StrataAdmin/Health", new JsonObject(), ct);

    public Task<CallResult> GetRoutingAsync(CancellationToken ct = default) =>
        PostRpcAsync("/strata.v1.StrataAdmin/GetRouting", WithDefaults(new JsonObject(), false), ct);

    public Task<CallResult> PutAsync(JsonObject args, CancellationToken ct = default)
    {
        var docBytes = Encoding.UTF8.GetByteCount(args["json"]?.ToJsonString() ?? "null");
        if (docBytes > MaxClientDocBytes)
        {
            throw new StrataException(
                "LimitExceeded",
                $"document size {docBytes} exceeds 2 MiB limit",
                "DOCUMENT_TOO_LARGE");
        }
        return PostRpcAsync("/strata.v1.StrataData/Put", WithDefaults(args, true), ct);
    }

    public Task<CallResult> GetAsync(JsonObject args, CancellationToken ct = default) =>
        PostRpcAsync("/strata.v1.StrataData/Get", WithDefaults(args, false), ct);

    public Task<CallResult> GetManyAsync(JsonObject args, CancellationToken ct = default) =>
        PostRpcAsync("/strata.v1.StrataData/GetMany", WithDefaults(args, false), ct);

    public Task<CallResult> PatchAsync(JsonObject args, CancellationToken ct = default) =>
        PostRpcAsync("/strata.v1.StrataData/Patch", WithDefaults(args, true), ct);

    public Task<CallResult> DeleteAsync(JsonObject args, CancellationToken ct = default) =>
        PostRpcAsync("/strata.v1.StrataData/Delete", WithDefaults(args, true), ct);

    public Task<CallResult> ScanAsync(JsonObject args, CancellationToken ct = default) =>
        PostRpcAsync("/strata.v1.StrataData/Scan", WithDefaults(args, false), ct);

    public Task<CallResult> ExplainAsync(JsonObject args, CancellationToken ct = default) =>
        PostRpcAsync("/strata.v1.StrataData/Explain", WithDefaults(args, false), ct);

    private JsonObject WithDefaults(JsonObject args, bool addIdempotency)
    {
        var copy = JsonNode.Parse(args.ToJsonString())?.AsObject() ?? new JsonObject();
        if (!copy.ContainsKey("keyspace"))
        {
            copy["keyspace"] = new JsonObject
            {
                ["namespace"] = _namespace,
                ["keyspace"] = _keyspace,
            };
        }
        if (addIdempotency && !copy.ContainsKey("idempotency_key"))
        {
            copy["idempotency_key"] = StrataKeyCodec.GenerateUuidV7();
        }
        return copy;
    }

    private async Task<CallResult> PostRpcAsync(string path, JsonObject payload, CancellationToken ct)
    {
        var bodyText = payload.ToJsonString();
        var attempts = 0;
        var authRefreshed = false;
        while (true)
        {
            attempts++;
            try
            {
                var token = await _tokens.GetTokenAsync(forceRefresh: false, ct);
                using var req = new HttpRequestMessage(HttpMethod.Post, _baseUrl + path);
                req.Content = new StringContent(bodyText, Encoding.UTF8, "application/json");
                if (!string.IsNullOrEmpty(token))
                {
                    req.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
                }
                using var resp = await _http.SendAsync(req, ct);
                var raw = await resp.Content.ReadAsStringAsync(ct);
                JsonElement parsed = string.IsNullOrWhiteSpace(raw)
                    ? JsonDocument.Parse("{}").RootElement.Clone()
                    : JsonDocument.Parse(raw).RootElement.Clone();

                var status = (int)resp.StatusCode;
                if (status == 200)
                {
                    if (parsed.ValueKind == JsonValueKind.Object &&
                        parsed.TryGetProperty("mode", out var modeProp) &&
                        modeProp.ValueKind == JsonValueKind.String &&
                        modeProp.GetString() == "UNSPECIFIED")
                    {
                        throw new StrataException(
                            "Internal",
                            "server returned UNSPECIFIED enum value",
                            "UNSPECIFIED_ENUM",
                            false,
                            attempts);
                    }
                    return new CallResult(parsed, attempts);
                }

                if (status == 401 && _tokens.CanRefresh && !authRefreshed)
                {
                    authRefreshed = true;
                    await _tokens.GetTokenAsync(forceRefresh: true, ct);
                    continue;
                }

                var err = StrataException.FromHttpStatus(status, parsed, attempts);
                if ((status == 429 || status == 503) && attempts <= _maxRetries)
                {
                    var waitMs = Math.Clamp(err.RetryAfterMs ?? 10, 1, 200);
                    await Task.Delay(waitMs, ct);
                    continue;
                }
                throw err;
            }
            catch (StrataException)
            {
                throw;
            }
            catch (Exception ex)
            {
                if (attempts <= _maxRetries)
                {
                    await Task.Delay(10, ct);
                    continue;
                }
                throw new StrataException(
                    "Unavailable",
                    ex.Message,
                    "CONNECTION_ERROR",
                    outcomeUnknown: true,
                    attempts: attempts);
            }
        }
    }

    public void Dispose()
    {
        _http.Dispose();
        _tokens.Dispose();
    }
}
