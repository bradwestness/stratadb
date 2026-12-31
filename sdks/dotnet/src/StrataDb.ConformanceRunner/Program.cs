using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using StrataDb.Client;

StrataClient? client = null;
string? line;
while ((line = await Console.In.ReadLineAsync()) is not null)
{
    var trimmed = line.Trim();
    if (trimmed.Length == 0)
    {
        continue;
    }
    var shouldClose = false;
    string output;
    try
    {
        var req = JsonNode.Parse(trimmed)?.AsObject()
            ?? throw new StrataException("InvalidArgument", "expected JSON object");
        var op = req["op"]?.GetValue<string>() ?? "";
        var reqArgs = req["args"] as JsonObject ?? new JsonObject();
        (output, shouldClose) = await HandleAsync(op, reqArgs);
    }
    catch (Exception ex)
    {
        output = ErrJson(ex);
    }
    await Console.Out.WriteLineAsync(output);
    await Console.Out.FlushAsync();
    if (shouldClose)
    {
        break;
    }
}
client?.Dispose();

byte[] DecodeHexArg(string hex)
{
    try
    {
        return Convert.FromHexString(hex);
    }
    catch (FormatException ex)
    {
        throw new StrataException("InvalidArgument", $"invalid hex argument: {ex.Message}");
    }
}

TokenProvider? BuildTokenProvider(JsonNode? raw)
{
    if (raw is not JsonArray arr || arr.Count == 0)
    {
        return null;
    }
    var tokens = arr.Select(n => n?.GetValue<string>() ?? "").ToArray();
    var idx = 0;
    var gate = new object();
    return (forceRefresh, _) =>
    {
        string tok;
        lock (gate)
        {
            if (forceRefresh && idx + 1 < tokens.Length)
            {
                idx++;
            }
            tok = tokens[idx];
        }
        return Task.FromResult(new AccessToken(tok, DateTimeOffset.UtcNow.AddHours(1)));
    };
}

async Task<(string, bool)> HandleAsync(string op, JsonObject args)
{
    switch (op)
    {
        case "configure":
            client?.Dispose();
            var provider = BuildTokenProvider(args["refresh_tokens"]);
            var bearer = provider is null ? args["bearer_token"]?.GetValue<string>() : null;
            client = new StrataClient(new StrataClientOptions
            {
                BaseUrl = args["base_url"]?.GetValue<string>() ?? "",
                DefaultNamespace = args["namespace"]?.GetValue<string>() ?? "default",
                DefaultKeyspace = args["keyspace"]?.GetValue<string>() ?? "default",
                MaxRetries = args["max_retries"]?.GetValue<int>() ?? 3,
                BearerToken = bearer,
                TokenProvider = provider,
            });
            return (OkJson(new JsonObject { ["configured"] = true }, 1), false);
        case "encode_key":
            var elems = ParseTypedElements(args["elements"]);
            var hex = Convert.ToHexStringLower(StrataKeyCodec.EncodeTuple(elems));
            return (OkJson(new JsonObject { ["hex"] = hex }, 1), false);
        case "field_name":
            var tr = KeyPatternParser.TranslateFieldName(
                args["name"]?.GetValue<string>() ?? "",
                args["policy"]?.GetValue<string>() ?? "exact");
            return (OkJson(new JsonObject { ["translated"] = tr }, 1), false);
        case "parse_pattern":
            var pat = KeyPatternParser.ParseKeyPattern(args["pattern"]?.GetValue<string>() ?? "");
            return (OkJson(new JsonObject { ["count"] = pat.Count }, 1), false);
        case "encrypt_field":
        {
            var keyId = args["key_id"]?.GetValue<string>() ?? "";
            var keyBytes = DecodeHexArg(args["key_hex"]?.GetValue<string>() ?? "");
            var aad = args["aad"]?.GetValue<string>() ?? "";
            var fe = new FieldEncryptor(keyId, keyBytes);
            var env = fe.EncryptValue(args["value"], aad);
            var envNode = JsonSerializer.SerializeToNode(env);
            return (OkJson(new JsonObject { ["envelope"] = envNode }, 1), false);
        }
        case "decrypt_field":
        {
            var keyId = args["key_id"]?.GetValue<string>() ?? "";
            var keyBytes = DecodeHexArg(args["key_hex"]?.GetValue<string>() ?? "");
            var aad = args["aad"]?.GetValue<string>() ?? "";
            var fe = new FieldEncryptor(keyId, keyBytes);
            EncryptedFieldEnvelope env;
            try
            {
                env = args["envelope"].Deserialize<EncryptedFieldEnvelope>()
                    ?? throw new StrataException("InvalidArgument", "missing envelope");
            }
            catch (JsonException ex)
            {
                throw new StrataException("InvalidArgument", $"invalid envelope JSON: {ex.Message}");
            }
            var plain = fe.DecryptValue<JsonNode?>(env, aad);
            return (OkJson(new JsonObject { ["value"] = plain }, 1), false);
        }
        case "close":
            return (OkJson(new JsonObject { ["closed"] = true }, 1), true);
        default:
            if (client is null)
            {
                throw new StrataException("InvalidArgument", "runner not configured", "NOT_CONFIGURED");
            }
            var ksObj = args["keyspace"] as JsonObject;
            var ns = ksObj?["namespace"]?.GetValue<string>();
            var ks = ksObj?["keyspace"]?.GetValue<string>();
            var res = op switch
            {
                "health" => await client.HealthAsync(),
                "get_routing" => await client.GetRoutingAsync(ns, ks),
                "describe_keyspace" => await client.DescribeKeyspaceAsync(ns, ks),
                "create_keyspace" => await client.CreateKeyspaceAsync(
                    args["spec"] as JsonObject ?? new JsonObject(),
                    args["if_not_exists"]?.GetValue<bool>() ?? true),
                "list_keyspaces" => await client.ListKeyspacesAsync(
                    args["namespace"]?.GetValue<string>()),
                "drop_keyspace" => await client.DropKeyspaceAsync(
                    ks,
                    ns,
                    args["grace_period_seconds"]?.GetValue<ulong>()),
                "undrop_keyspace" => await client.UndropKeyspaceAsync(ks, ns),
                "list_consumers" => await client.ListConsumersAsync(ks, ns),
                "drop_consumer" => await client.DropConsumerAsync(
                    args["consumer_group"]?.GetValue<string>() ?? "",
                    args["force"]?.GetValue<bool>() ?? false,
                    ks,
                    ns),
                "get_index_advice" => await client.GetIndexAdviceAsync(ks, ns),
                "get_as_of" => await client.GetAsOfAsync(
                    args["key"] as JsonArray ?? new JsonArray(),
                    args["as_of_micros"]?.GetValue<long>() ?? 0,
                    args["consistency"]?.GetValue<string>(),
                    ks,
                    ns),
                "history" => await client.HistoryAsync(
                    args["key"] as JsonArray ?? new JsonArray(),
                    args["as_of_micros"]?.GetValue<long>(),
                    args["since_micros"]?.GetValue<long>(),
                    args["limit"]?.GetValue<uint>() ?? 100,
                    args["reverse"]?.GetValue<bool>() ?? false,
                    ks,
                    ns),
                "aggregate" => await client.AggregateAsync(
                    args["pattern"] as JsonArray ?? new JsonArray(),
                    args["metrics"] as JsonArray ?? new JsonArray(),
                    (args["group_by"] as JsonArray)?.Select(n => n?.GetValue<string>() ?? ""),
                    args["filter_cel"]?.GetValue<string>(),
                    args["consistency"]?.GetValue<string>(),
                    args["include_metrics"]?.GetValue<bool>() ?? false,
                    ks,
                    ns),
                "watch" => await client.WatchBatchAsync(
                    args["pattern"] as JsonArray ?? new JsonArray(),
                    args["filter_cel"]?.GetValue<string>(),
                    args["include_initial"]?.GetValue<bool>() ?? false,
                    args["partition_id"]?.GetValue<string>(),
                    args["max_items"]?.GetValue<uint>() ?? 100,
                    args["wait_ms"]?.GetValue<uint>() ?? 200,
                    ks,
                    ns),
                "put" => await client.PutAsync(args),
                "get" => await client.GetAsync(args),
                "get_many" => await client.GetManyAsync(args),
                "patch" => await client.PatchAsync(args),
                "delete" => await client.DeleteAsync(args),
                "batch" => await client.BatchAsync(args),
                "scan" => await client.ScanAsync(args),
                "explain" => await client.ExplainAsync(args),
                "snapshot" => await client.SnapshotAsync(args),
                "ensure_consumer" => await client.EnsureConsumerAsync(
                    args["consumer_group"]?.GetValue<string>() ?? "",
                    args["principal"]?.GetValue<string>() ?? "dotnet-runner",
                    ns,
                    ks),
                "subscribe" => await client.SubscribeBatchAsync(args),
                "checkpoint" => await client.CheckpointAsync(args),
                "get_checkpoints" => await client.GetCheckpointsAsync(
                    args["consumer_group"]?.GetValue<string>() ?? "", ns, ks),
                _ => throw new StrataException("InvalidArgument", $"unsupported op '{op}'", "UNKNOWN_OP"),
            };
            return (OkJson(JsonNode.Parse(res.Value.GetRawText()), res.Attempts), false);
    }
}

static List<KeyElement> ParseTypedElements(JsonNode? raw)
{
    if (raw is not JsonArray arr)
    {
        throw new StrataException("InvalidArgument", "missing elements array");
    }
    var list = new List<KeyElement>(arr.Count);
    foreach (var item in arr)
    {
        var obj = item?.AsObject() ?? throw new StrataException("InvalidArgument", "element must be object");
        var ty = obj["type"]?.GetValue<string>() ?? "";
        var val = obj["value"];
        list.Add(ty switch
        {
            "null" => KeyElement.Null(),
            "bool" => KeyElement.Bool(val?.GetValue<bool>() ?? false),
            "string" => KeyElement.String(val?.GetValue<string>() ?? ""),
            "bytes" => KeyElement.Bytes(Convert.FromHexString(val?.GetValue<string>() ?? "")),
            "int64" => KeyElement.Int64(ParseInt64(val)),
            "timestamp" => KeyElement.Timestamp(ParseInt64(val)),
            "uint64" => KeyElement.Uint64(ParseUint64(val)),
            "float64" => KeyElement.Float64(ParseFloat64(val)),
            "uuid" => KeyElement.Uuid(Guid.Parse(val?.GetValue<string>() ?? "")),
            _ => throw new StrataException("InvalidArgument", $"unknown element type '{ty}'"),
        });
    }
    return list;
}

static long ParseInt64(JsonNode? node) => node switch
{
    JsonValue v when v.TryGetValue<long>(out var l) => l,
    JsonValue v when v.TryGetValue<string>(out var s) => long.Parse(s, CultureInfo.InvariantCulture),
    _ => throw new StrataException("InvalidArgument", "invalid int64"),
};

static ulong ParseUint64(JsonNode? node) => node switch
{
    JsonValue v when v.TryGetValue<ulong>(out var u) => u,
    JsonValue v when v.TryGetValue<string>(out var s) => ulong.Parse(s, CultureInfo.InvariantCulture),
    _ => throw new StrataException("InvalidArgument", "invalid uint64"),
};

static double ParseFloat64(JsonNode? node) => node switch
{
    JsonValue v when v.TryGetValue<string>(out var s) && s.Equals("NaN", StringComparison.OrdinalIgnoreCase) => double.NaN,
    JsonValue v when v.TryGetValue<double>(out var d) => d,
    _ => throw new StrataException("InvalidArgument", "invalid float64"),
};

static string OkJson(JsonNode? value, int attempts) =>
    new JsonObject
    {
        ["ok"] = true,
        ["value"] = value,
        ["error"] = null,
        ["attempts"] = attempts,
    }.ToJsonString();

static string ErrJson(Exception ex)
{
    if (ex is StrataException se)
    {
        return new JsonObject
        {
            ["ok"] = false,
            ["value"] = null,
            ["error"] = new JsonObject
            {
                ["kind"] = se.Kind,
                ["reason"] = se.Reason,
                ["message"] = se.Message,
                ["outcome_unknown"] = se.OutcomeUnknown,
            },
            ["attempts"] = se.Attempts,
        }.ToJsonString();
    }
    return new JsonObject
    {
        ["ok"] = false,
        ["value"] = null,
        ["error"] = new JsonObject
        {
            ["kind"] = "Internal",
            ["reason"] = "INTERNAL",
            ["message"] = ex.Message,
            ["outcome_unknown"] = false,
        },
        ["attempts"] = 1,
    }.ToJsonString();
}
