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

async Task<(string, bool)> HandleAsync(string op, JsonObject args)
{
    switch (op)
    {
        case "configure":
            client?.Dispose();
            client = new StrataClient(
                args["base_url"]?.GetValue<string>() ?? "",
                args["namespace"]?.GetValue<string>() ?? "default",
                args["keyspace"]?.GetValue<string>() ?? "default",
                args["max_retries"]?.GetValue<int>() ?? 3);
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
        case "close":
            return (OkJson(new JsonObject { ["closed"] = true }, 1), true);
        default:
            if (client is null)
            {
                throw new StrataException("InvalidArgument", "runner not configured", "NOT_CONFIGURED");
            }
            var res = op switch
            {
                "health" => await client.HealthAsync(),
                "get_routing" => await client.GetRoutingAsync(),
                "put" => await client.PutAsync(args),
                "get" => await client.GetAsync(args),
                "get_many" => await client.GetManyAsync(args),
                "patch" => await client.PatchAsync(args),
                "delete" => await client.DeleteAsync(args),
                "scan" => await client.ScanAsync(args),
                "explain" => await client.ExplainAsync(args),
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
