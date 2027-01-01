using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using StrataDb.Client;

static void AssertEq<T>(T actual, T expected, string label)
{
    if (!EqualityComparer<T>.Default.Equals(actual, expected))
    {
        throw new Exception($"FAIL [{label}]: expected '{expected}', got '{actual}'");
    }
}

// 1. Canonical FoundationDB binary key tuple vectors + RFC 9562 big-endian UUID.
AssertEq(
    Convert.ToHexStringLower(StrataKeyCodec.EncodeTuple([KeyElement.String("audio"), KeyElement.Int64(42)])),
    "02617564696f00152a",
    "string+int64");
AssertEq(
    Convert.ToHexStringLower(StrataKeyCodec.EncodeTuple([KeyElement.Null(), KeyElement.Bool(false), KeyElement.Bool(true)])),
    "002627",
    "null+bools");
AssertEq(
    Convert.ToHexStringLower(StrataKeyCodec.EncodeTuple([KeyElement.Bytes([0x01, 0x00, 0x02])])),
    "010100ff0200",
    "escaped bytes");
AssertEq(
    Convert.ToHexStringLower(StrataKeyCodec.EncodeTuple([KeyElement.Int64(-1), KeyElement.Int64(0), KeyElement.Uint64(ulong.MaxValue)])),
    "13fe141dffffffffffffffff",
    "neg int + zero + uint64 max");
AssertEq(
    Convert.ToHexStringLower(StrataKeyCodec.EncodeTuple([KeyElement.Float64(-0.0)])),
    "218000000000000000",
    "-0.0 normalized");
AssertEq(
    Convert.ToHexStringLower(StrataKeyCodec.EncodeTuple([KeyElement.Uuid(Guid.Parse("01947c2a-3f5b-7a10-8000-010203040506"))])),
    "3001947c2a3f5b7a108000010203040506",
    "RFC 9562 big-endian UUID");

var rejectedNan = false;
try
{
    StrataKeyCodec.EncodeTuple([KeyElement.Float64(double.NaN)]);
}
catch (StrataException ex) when (ex.Kind == "InvalidArgument")
{
    rejectedNan = true;
}
AssertEq(rejectedNan, true, "NaN rejected");

// 2. Field naming, KeyPattern, and UUIDv7 chronological order.
AssertEq(KeyPatternParser.TranslateFieldName("display_name", "camel_case"), "displayName", "camelCase");
AssertEq(KeyPatternParser.TranslateFieldName("displayName", "snake_case"), "display_name", "snake_case");
AssertEq(KeyPatternParser.TranslateFieldName("unit_price_cents", "pascal_case"), "UnitPriceCents", "PascalCase");
AssertEq(KeyPatternParser.TranslateFieldName("Raw_Key-1", "exact"), "Raw_Key-1", "exact");

var pat = KeyPatternParser.ParseKeyPattern("*:audio:my\\:brand:0x0102");
AssertEq(pat.Count, 4, "pattern length");
AssertEq(pat[0].IsAny, true, "wildcard");

var u1 = StrataKeyCodec.GenerateUuidV7(1735387200000);
var u2 = StrataKeyCodec.GenerateUuidV7(1735387200500);
AssertEq(string.CompareOrdinal(u1, u2) < 0, true, "UUIDv7 lexical order");

// 3. AES-256-GCM FieldEncryptor + microsecond StrataKey timestamps + ChangeFeedProcessor DLQ replay.
var rawKey = Enumerable.Repeat((byte)7, 32).ToArray();
var enc = new FieldEncryptor("kms-dotnet-1", rawKey);
var env = enc.EncryptValue(new Dictionary<string, string> { ["ssn"] = "999-00-1111" }, "tenant-a");
AssertEq(env.StrataEnc.Alg, "AES-256-GCM", "canonical AES-256-GCM alg");
AssertEq(env.StrataEnc.NonceHex.Length, 24, "12-byte GCM nonce hex");
var plain = enc.DecryptValue<Dictionary<string, string>>(env, "tenant-a");
AssertEq(plain["ssn"], "999-00-1111", "AES-GCM decrypt");

var tsExact = DateTimeOffset.UnixEpoch.AddSeconds(10).AddTicks(123_450); // 10_012_345 us
var tsJson = StrataKey.Of(tsExact).ToJsonArray()[0]!.AsObject();
AssertEq(tsJson["$ts"]!.GetValue<long>(), 10_012_345L, "sub-millisecond DateTimeOffset microseconds preserved");
var dtUtc = new DateTime(DateTimeOffset.UnixEpoch.Ticks + 5_000_780L, DateTimeKind.Utc);
var dtJson = StrataKey.Of(dtUtc).ToJsonArray()[0]!.AsObject();
AssertEq(dtJson["$ts"]!.GetValue<long>(), 500_078L, "sub-millisecond UTC DateTime microseconds preserved");

var proc = new ChangeFeedProcessor("orders", "DeadLetter", maxAttempts: 2);
var failSecond = true;
void Handler(FeedRecord rec)
{
    if (rec.Position == 2 && failSecond)
    {
        throw new InvalidOperationException("transient");
    }
}
var outcome = proc.ProcessBatch(
    [new FeedRecord("p0", 1, ["a"], null), new FeedRecord("p0", 2, ["b"], null)],
    Handler);
AssertEq(outcome.Processed, 1, "single record isolation");
AssertEq(outcome.DeadLettered.Count, 1, "one dead letter");

failSecond = false;
AssertEq(proc.ReplayDeadLetters(Handler), 1, "replayed dead letter");
AssertEq(proc.PendingDeadLetters().Count, 0, "empty DLQ after replay");

// 4. Typed generic StrataKeyspace<T> + custom JsonSerializerOptions (snake_case) + TokenProvider 401 refresh + full spec parity.
await VerifyTypedKeyspaceRoundTripAsync();
await VerifyTokenProviderRefreshAsync();
await ParityTests.RunAllAsync();
await FeedProcessorTests.RunAllAsync();
await AdminTests.RunAllAsync();
await QueryExtTests.RunAllAsync();
await CompetingTests.RunAllAsync();
await SecurityPolicyTests.RunAllAsync();

Console.WriteLine("StrataDb.Client.Tests: ALL PASSED");

static async Task VerifyTokenProviderRefreshAsync()
{
    using var tcpProbe = new TcpListener(IPAddress.Loopback, 0);
    tcpProbe.Start();
    var port = ((IPEndPoint)tcpProbe.LocalEndpoint).Port;
    tcpProbe.Stop();

    using var listener = new HttpListener();
    listener.Prefixes.Add($"http://127.0.0.1:{port}/");
    listener.Start();

    using var cts = new CancellationTokenSource();
    var serverTask = Task.Run(async () =>
    {
        while (!cts.IsCancellationRequested)
        {
            HttpListenerContext ctx;
            try
            {
                ctx = await listener.GetContextAsync();
            }
            catch
            {
                break;
            }
            var auth = ctx.Request.Headers["Authorization"];
            var isFresh = auth == "Bearer token-v2";
            ctx.Response.StatusCode = isFresh ? 200 : 401;
            var body = isFresh
                ? """{"node_id":"n1","ready":true}"""
                : """{"code":"Unauthenticated","reason":"TOKEN_EXPIRED","message":"expired"}""";
            var bytes = Encoding.UTF8.GetBytes(body);
            ctx.Response.ContentType = "application/json";
            ctx.Response.ContentLength64 = bytes.Length;
            await ctx.Response.OutputStream.WriteAsync(bytes);
            ctx.Response.Close();
        }
    });

    var providerCalls = 0;
    var forcedCalls = 0;
    using var client = new StrataClient(new StrataClientOptions
    {
        BaseUrl = $"http://127.0.0.1:{port}",
        TokenProvider = (forceRefresh, _) =>
        {
            providerCalls++;
            if (forceRefresh)
            {
                forcedCalls++;
                return Task.FromResult(new AccessToken("token-v2", DateTimeOffset.UtcNow.AddHours(1)));
            }
            return Task.FromResult(new AccessToken("token-v1-stale", DateTimeOffset.UtcNow.AddHours(1)));
        },
    });

    // First call sends stale token-v1 -> server returns 401 -> single forced refresh -> succeeds with token-v2!
    var h1 = await client.HealthAsync();
    AssertEq(h1.Attempts, 2, "401 triggered 1 forced refresh retry");
    AssertEq(forcedCalls, 1, "forced refresh called once");
    AssertEq(providerCalls, 2, "initial + forced refresh");

    // Second call reuses cached token-v2 without re-invoking provider!
    var h2 = await client.HealthAsync();
    AssertEq(h2.Attempts, 1, "cached token reused");
    AssertEq(providerCalls, 2, "provider not called again while token valid");

    cts.Cancel();
    listener.Stop();
    await serverTask;
}

static async Task VerifyTypedKeyspaceRoundTripAsync()
{
    using var tcpProbe = new TcpListener(IPAddress.Loopback, 0);
    tcpProbe.Start();
    var port = ((IPEndPoint)tcpProbe.LocalEndpoint).Port;
    tcpProbe.Stop();

    var prefix = $"http://127.0.0.1:{port}/";
    using var listener = new HttpListener();
    listener.Prefixes.Add(prefix);
    listener.Start();

    var store = new Dictionary<string, string>();
    var capturedPutBody = "";
    using var cts = new CancellationTokenSource();
    var serverTask = Task.Run(async () =>
    {
        while (!cts.IsCancellationRequested)
        {
            HttpListenerContext ctx;
            try
            {
                ctx = await listener.GetContextAsync();
            }
            catch
            {
                break;
            }
            using var reader = new StreamReader(ctx.Request.InputStream, Encoding.UTF8);
            var reqText = await reader.ReadToEndAsync();
            using var doc = JsonDocument.Parse(reqText);
            var root = doc.RootElement;
            string respJson = "{}";

            switch (ctx.Request.Url?.AbsolutePath)
            {
                case "/strata.v1.StrataData/Put":
                    capturedPutBody = root.GetProperty("json").GetRawText();
                    store["k1"] = capturedPutBody;
                    respJson = """{"version":{"epoch":1,"position":7},"deduplicated":false}""";
                    break;
                case "/strata.v1.StrataData/Get":
                    respJson = $$$"""{"document":{"key":["audio","sku-1"],"json":{{{store["k1"]}}},"version":{"epoch":1,"position":7},"updated_at_micros":12345}}""";
                    break;
                case "/strata.v1.StrataData/Patch":
                    store["k1"] = """{"display_title":"Synth Mk2","unit_price":349}""";
                    respJson = $$$"""{"version":{"epoch":1,"position":8},"document":{"key":["audio","sku-1"],"json":{{{store["k1"]}}},"version":{"epoch":1,"position":8}},"deduplicated":false}""";
                    break;
                case "/strata.v1.StrataData/Scan":
                    respJson = $$$"""{"documents":[{"key":["audio","sku-1"],"json":{{{store["k1"]}}},"version":{"epoch":1,"position":8}}],"filter_errors":0,"metrics":{"keys_examined":1,"docs_returned":1,"seeks":1}}""";
                    break;
                case "/strata.v1.StrataData/Delete":
                    respJson = $$$"""{"deleted":true,"version":{"epoch":1,"position":9},"previous":{"key":["audio","sku-1"],"json":{{{store["k1"]}}},"version":{"epoch":1,"position":8}},"deduplicated":false}""";
                    break;
            }

            var bytes = Encoding.UTF8.GetBytes(respJson);
            ctx.Response.StatusCode = 200;
            ctx.Response.ContentType = "application/json";
            ctx.Response.ContentLength64 = bytes.Length;
            await ctx.Response.OutputStream.WriteAsync(bytes);
            ctx.Response.Close();
        }
    });

    var customOpts = new JsonSerializerOptions
    {
        PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
    };
    using var client = new StrataClient(new StrataClientOptions
    {
        BaseUrl = $"http://127.0.0.1:{port}",
        DefaultNamespace = "default",
        DefaultKeyspace = "products",
        SerializerOptions = customOpts,
    });
    var products = client.GetKeyspace<TestProduct>("products");
    var key = StrataKey.Of("audio", "sku-1");

    var putRes = await products.PutAsync(key, new TestProduct("Synth", 299), new PutOptions { IfNotExists = true });
    AssertEq(putRes.Version.Position, 7UL, "put version");
    AssertEq(capturedPutBody.Contains("\"display_title\":\"Synth\"", StringComparison.Ordinal), true, "custom snake_case serializer");

    var fetched = await products.GetAsync(key);
    AssertEq(fetched is not null, true, "get found");
    AssertEq(fetched!.Value.DisplayTitle, "Synth", "deserialized title");
    AssertEq(fetched.Value.UnitPrice, 299, "deserialized price");

    var patched = await products.PatchAsync(key, [PatchOp.Set("/display_title", "Synth Mk2"), PatchOp.Increment("/unit_price", 50)]);
    AssertEq(patched.Document!.Value.DisplayTitle, "Synth Mk2", "patched title");
    AssertEq(patched.Document.Value.UnitPrice, 349, "patched price");

    var scanned = new List<TestProduct>();
    await foreach (var item in products.ScanAllAsync("audio:*", new ScanOptions { IncludeMetrics = true }))
    {
        scanned.Add(item.Value);
    }
    AssertEq(scanned.Count, 1, "ScanAllAsync count");
    AssertEq(scanned[0].UnitPrice, 349, "ScanAllAsync item");

    var deleted = await products.DeleteAsync(key);
    AssertEq(deleted.Deleted, true, "deleted");
    AssertEq(deleted.Previous!.Value.DisplayTitle, "Synth Mk2", "delete previous doc");

    cts.Cancel();
    listener.Stop();
    await serverTask;
}

sealed record TestProduct(string DisplayTitle, int UnitPrice);
