using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace StrataDb.Client;

public sealed record CallResult(JsonElement Value, int Attempts);

/// <summary>Connect / HTTP-JSON StrataDB .NET client with retries and RFC 9562 UUIDv7 idempotency.</summary>
public sealed class StrataClient : IDisposable
{
    public const int MaxClientDocBytes = 2 * 1024 * 1024;

    private readonly string _baseUrl;
    private readonly string _namespace;
    private readonly string _keyspace;
    private readonly int _maxRetries;
    private readonly string? _bearerToken;
    private readonly HttpClient _http;

    public StrataClient(
        string baseUrl,
        string @namespace = "default",
        string keyspace = "default",
        int maxRetries = 3,
        string? bearerToken = null)
    {
        _baseUrl = baseUrl.TrimEnd('/');
        _namespace = @namespace;
        _keyspace = keyspace;
        _maxRetries = Math.Max(0, maxRetries);
        _bearerToken = bearerToken;
        _http = new HttpClient { Timeout = TimeSpan.FromSeconds(10) };
    }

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
        while (true)
        {
            attempts++;
            try
            {
                using var req = new HttpRequestMessage(HttpMethod.Post, _baseUrl + path);
                req.Content = new StringContent(bodyText, Encoding.UTF8, "application/json");
                if (!string.IsNullOrEmpty(_bearerToken))
                {
                    req.Headers.Authorization = new AuthenticationHeaderValue("Bearer", _bearerToken);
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

    public void Dispose() => _http.Dispose();
}
