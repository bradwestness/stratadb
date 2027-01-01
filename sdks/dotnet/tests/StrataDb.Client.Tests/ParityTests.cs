using System.Net;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using StrataDb.Client;

internal static class ParityTests
{
    public static async Task RunAllAsync()
    {
        VerifySpecDefaultsAndValidation();
        await VerifyAuthCoalescingRedirectsBatchAndFeedAsync();
        await VerifyZonePreferredEventualRoutingAsync();
    }

    private static void VerifySpecDefaultsAndValidation()
    {
        var opts = new StrataClientOptions { BaseUrl = "http://127.0.0.1:8080" };
        if (opts.TokenRefreshAhead != TimeSpan.FromMinutes(5))
        {
            throw new Exception($"expected 5 min refresh ahead, got {opts.TokenRefreshAhead}");
        }
        if (opts.OperationTimeout != TimeSpan.FromSeconds(30) || opts.AttemptTimeout != TimeSpan.FromSeconds(5))
        {
            throw new Exception("timeout defaults did not match client-behavior.md §2");
        }

        // Sub-second TTL rejected client-side (TT-05)
        try
        {
            _ = new PutOptions { Ttl = TimeSpan.FromMilliseconds(500) }.ResolveValidatedTtlSeconds();
            throw new Exception("expected sub-second TTL to be rejected");
        }
        catch (StrataException ex) when (ex.Kind == "InvalidArgument") { }

        // Naive DateTime rejected client-side (§3)
        try
        {
            _ = StrataKey.Of(new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Unspecified)).ToJsonArray();
            throw new Exception("expected naive DateTime to be rejected");
        }
        catch (StrataException ex) when (ex.Kind == "InvalidArgument") { }

        // UTC DateTimeOffset accepted
        var tsArr = StrataKey.Of(DateTimeOffset.UnixEpoch.AddSeconds(42)).ToJsonArray();
        if (tsArr[0]?["$ts"]?.GetValue<long>() != 42_000_000L)
        {
            throw new Exception("expected UTC microsecond $ts encoding");
        }

        // Invalid bearer token rejected fail-closed
        try
        {
            _ = new StrataClient(new StrataClientOptions { BaseUrl = "http://127.0.0.1:1", BearerToken = "bad\r\ntoken" });
            throw new Exception("expected CR/LF bearer token rejection");
        }
        catch (StrataException ex) when (ex.Kind == "Unauthenticated") { }

        // Canonical DLQ idempotency key format
        var dlKey = ChangeFeedProcessor.DeadLetterIdempotencyKey("p0", 42, 1);
        if (dlKey != "dl:p0:42:1")
        {
            throw new Exception($"unexpected DLQ key {dlKey}");
        }
    }

    private static async Task VerifyAuthCoalescingRedirectsBatchAndFeedAsync()
    {
        var port = GetFreePort();
        var baseUrl = $"http://127.0.0.1:{port}/";
        using var listener = new HttpListener();
        listener.Prefixes.Add(baseUrl);
        listener.Start();

        var tokenCalls = 0;
        var currentValidToken = "jwt-v2";
        var checkpointsSaved = 0;
        var cts = new CancellationTokenSource();

        var serverTask = Task.Run(async () =>
        {
            while (!cts.IsCancellationRequested)
            {
                HttpListenerContext ctx;
                try { ctx = await listener.GetContextAsync(); }
                catch { break; }
                var path = ctx.Request.Url?.AbsolutePath ?? "";
                var auth = ctx.Request.Headers["Authorization"] ?? "";
                using var sr = new StreamReader(ctx.Request.InputStream, Encoding.UTF8);
                var body = await sr.ReadToEndAsync();
                var (status, respJson) = HandleRequest(path, auth, body, currentValidToken, ref checkpointsSaved);
                ctx.Response.StatusCode = status;
                ctx.Response.ContentType = status == 401 ? "text/plain" : "application/json";
                var bytes = Encoding.UTF8.GetBytes(respJson);
                await ctx.Response.OutputStream.WriteAsync(bytes);
                ctx.Response.Close();
            }
        });

        try
        {
            using var client = new StrataClient(new StrataClientOptions
            {
                BaseUrl = baseUrl.TrimEnd('/'),
                TokenRefreshAhead = TimeSpan.FromMinutes(5),
                PreRegisteredKeyspaces = ["products"],
                TokenProvider = (force, _) =>
                {
                    var n = Interlocked.Increment(ref tokenCalls);
                    var tok = (n == 1 && !force) ? "jwt-v1-stale" : currentValidToken;
                    return Task.FromResult(new AccessToken(tok, DateTimeOffset.UtcNow.AddHours(1)));
                },
            });

            // Concurrent 401 storm coalesces to 1 refresh + handles non-JSON 401 body!
            await Task.WhenAll(
                client.HealthAsync(),
                client.DescribeKeyspaceAsync("default", "products"));
            if (tokenCalls != 2)
            {
                throw new Exception($"expected 2 token provider calls (initial + 1 coalesced 401 refresh), got {tokenCalls}");
            }

            // Direct refreshed-token reuse even when refreshed token TTL < TokenRefreshAhead!
            var shortTtlCalls = 0;
            using (var shortClient = new StrataClient(new StrataClientOptions
            {
                BaseUrl = baseUrl.TrimEnd('/'),
                TokenRefreshAhead = TimeSpan.FromMinutes(5),
                TokenProvider = (force, _) =>
                {
                    var n = Interlocked.Increment(ref shortTtlCalls);
                    var tok = !force ? "jwt-v1-stale" : currentValidToken;
                    return Task.FromResult(new AccessToken(tok, DateTimeOffset.UtcNow.AddSeconds(30)));
                },
            }))
            {
                await shortClient.HealthAsync();
                if (shortTtlCalls != 2)
                {
                    throw new Exception($"expected 2 calls for short-TTL 401 retry (direct reuse), got {shortTtlCalls}");
                }
            }

            // StartAsync validates pre-registered keyspace
            await client.StartAsync();

            // Atomic Batch + ScanAllAsync pagination + IndexScanAsync with sourceVersion verify
            var ks = client.GetKeyspace<JsonObject>("products");
            var batchRes = await ks.BatchAsync([
                BatchWriteOp.Put(StrataKey.Of("a"), new JsonObject { ["name"] = "A" }),
                BatchWriteOp.Delete(StrataKey.Of("b")),
            ]);
            if (batchRes.Value.GetProperty("results").GetArrayLength() != 2)
            {
                throw new Exception("expected 2 batch results");
            }

            var all = new List<StrataDocument<JsonObject>>();
            await foreach (var doc in ks.ScanAllAsync("*"))
            {
                all.Add(doc);
            }
            if (all.Count != 2)
            {
                throw new Exception($"expected 2 paginated ScanAllAsync docs, got {all.Count}");
            }

            var idxDocs = await ks.IndexScanAsync("by_brand", "*");
            if (idxDocs.Count != 1)
            {
                throw new Exception($"expected 1 verified index doc (stale dropped), got {idxDocs.Count}");
            }

            // DeleteAsync forwards DeleteOptions.Durability and enforces achieved_durability!
            await ks.DeleteAsync(StrataKey.Of("a"), new DeleteOptions { Durability = WriteDurability.Archived, IdempotencyKey = "confirmed" });
            var unconfirmedRejected = false;
            try
            {
                await ks.DeleteAsync(StrataKey.Of("a"), new DeleteOptions { Durability = WriteDurability.Archived, IdempotencyKey = "legacy" });
            }
            catch (StrataException ex) when (ex.Reason == "ARCHIVE_DURABILITY_UNCONFIRMED" && ex.OutcomeUnknown)
            {
                unconfirmedRejected = true;
            }
            if (!unconfirmedRejected)
            {
                throw new Exception("expected unconfirmed ARCHIVED DeleteAsync to throw ARCHIVE_DURABILITY_UNCONFIRMED");
            }
            await ks.DeleteRangeAsync(StrataKey.Of("a"), StrataKey.Of("z"), 10);
            await client.SetUpgradeGateAsync(true, "rollout", "1.0.0-rc.1");
            await client.GetUpgradeGateAsync();

            // LiveChangeFeedProcessor EnsureConsumer + Subscribe + Checkpoint
            var liveProc = new LiveChangeFeedProcessor(client, "cg_dotnet", "default", "products");
            await liveProc.StartAsync();
            var outcome = await liveProc.PollAndProcessAsync(_ => { }, fromBeginning: true);
            if (outcome.Processed != 1 || checkpointsSaved != 1)
            {
                throw new Exception($"unexpected live processor outcome processed={outcome.Processed} cp={checkpointsSaved}");
            }
        }
        finally
        {
            cts.Cancel();
            listener.Stop();
            await serverTask;
        }
    }

    private static (int, string) HandleRequest(string path, string auth, string body, string validToken, ref int checkpoints)
    {
        if (auth != $"Bearer {validToken}")
        {
            return (401, "Gateway Unauthorized"); // non-JSON 401 proves status-first parsing!
        }
        return path switch
        {
            "/strata.v1.StrataAdmin/Health" => (200, """{"ready":true,"node_id":"m1"}"""),
            "/strata.v1.StrataAdmin/DescribeKeyspace" => (200, """{"spec":{"indexes":[{"name":"by_brand","state":2}]},"routing_version":1}"""),
            "/strata.v1.StrataAdmin/EnsureConsumer" => (200, """{"consumer_group":"cg_dotnet","lease_keyspace":"products.leases.cg_dotnet","deadletter_keyspace":"products.deadletter.cg_dotnet","created":true,"recreated":false}"""),
            "/strata.v1.StrataData/Batch" => (200, """{"version":{"epoch":1,"position":5},"results":[{"op":"put"},{"op":"delete"}],"deduplicated":false}"""),
            "/strata.v1.StrataData/Scan" when body.Contains("products.index.by_brand") => (200, """{"documents":[{"key":["sony","1"],"json":{"sourceKey":["a"],"sourceEpoch":1,"sourcePosition":5},"version":{"epoch":1,"position":1}},{"key":["sony","2"],"json":{"sourceKey":["stale"],"sourceEpoch":1,"sourcePosition":99},"version":{"epoch":1,"position":2}},{"key":["sony","3"],"json":{"sourceKey":["dead"],"dead":true,"sourceEpoch":1,"sourcePosition":1},"version":{"epoch":1,"position":3}}]}"""),
            "/strata.v1.StrataData/Scan" when body.Contains("tok-page-2") => (200, """{"documents":[{"key":["k2"],"json":{"n":2},"version":{"epoch":1,"position":2}}],"next_page_token":null}"""),
            "/strata.v1.StrataData/Scan" => (200, """{"documents":[{"key":["k1"],"json":{"n":1},"version":{"epoch":1,"position":1}}],"next_page_token":"tok-page-2"}"""),
            "/strata.v1.StrataData/GetMany" => (200, """{"items":[{"request_index":0,"document":{"key":["a"],"json":{"ok":true},"version":{"epoch":1,"position":5}}},{"request_index":1,"document":{"key":["stale"],"json":{"ok":false},"version":{"epoch":1,"position":3}}}]}"""),
            "/strata.v1.StrataData/Delete" when body.Contains("\"durability\":\"archived\"") && body.Contains("confirmed") => (200, """{"deleted":true,"version":{"epoch":1,"position":6},"achieved_durability":2}"""),
            "/strata.v1.StrataData/Delete" => (200, """{"deleted":true,"version":{"epoch":1,"position":6},"achieved_durability":1}"""),
            "/strata.v1.StrataData/DeleteRange" => (200, """{"deleted_count":1,"has_more":false,"achieved_durability":1}"""),
            "/strata.v1.StrataAdmin/SetUpgradeGate" => (200, """{"paused":true,"target_version":"1.0.0-rc.1","updated_at_micros":10,"reason":"rollout"}"""),
            "/strata.v1.StrataAdmin/GetUpgradeGate" => (200, """{"configured":true,"paused":true,"target_version":"1.0.0-rc.1","updated_at_micros":10,"reason":"rollout"}"""),
            "/strata.v1.StrataFeed/Subscribe" => (200, """{"items":[{"type":"change","cursor":{"partition_id":"p0","epoch":1,"position":7},"key":["a"],"kind":"upsert","payload":{"new_json":{"ok":true}}}]}"""),
            "/strata.v1.StrataFeed/Checkpoint" => HandleCheckpoint(ref checkpoints),
            _ => (404, """{"reason":"ROUTE_NOT_FOUND","message":"not found"}"""),
        };
    }

    private static (int, string) HandleCheckpoint(ref int checkpoints)
    {
        Interlocked.Increment(ref checkpoints);
        return (200, """{"updated_count":1}""");
    }

    private static int GetFreePort()
    {
        using var l = new System.Net.Sockets.TcpListener(IPAddress.Loopback, 0);
        l.Start();
        return ((IPEndPoint)l.LocalEndpoint).Port;
    }

    private static async Task VerifyZonePreferredEventualRoutingAsync()
    {
        var portOwner = GetFreePort();
        var portWarm = GetFreePort();
        var ownerUrl = $"http://127.0.0.1:{portOwner}";
        var warmUrl = $"http://127.0.0.1:{portWarm}";
        using var ownerListener = new HttpListener();
        using var warmListener = new HttpListener();
        ownerListener.Prefixes.Add(ownerUrl + "/");
        warmListener.Prefixes.Add(warmUrl + "/");
        ownerListener.Start();
        warmListener.Start();
        var warmHits = 0;
        var ownerHits = 0;
        using var cts = new CancellationTokenSource();

        var t1 = Task.Run(async () =>
        {
            while (!cts.IsCancellationRequested)
            {
                HttpListenerContext ctx;
                try { ctx = await ownerListener.GetContextAsync(); } catch { break; }
                var path = ctx.Request.Url?.AbsolutePath ?? "";
                var respJson = path.EndsWith("/GetRouting", StringComparison.Ordinal)
                    ? $$"""{"routing_version":1,"partitions":[{"partition_id":"p1","owner_addr":"{{ownerUrl}}","owner_zone":"az-a","replica_addrs":["{{ownerUrl}}","{{warmUrl}}"],"replica_zones":["az-a","az-b"]}]}"""
                    : """{"document":{"key":["k1"],"json":{"from":"owner"},"version":{"epoch":1,"position":1}}}""";
                if (path.EndsWith("/Get", StringComparison.Ordinal))
                {
                    Interlocked.Increment(ref ownerHits);
                }
                ctx.Response.StatusCode = 200;
                ctx.Response.ContentType = "application/json";
                await ctx.Response.OutputStream.WriteAsync(Encoding.UTF8.GetBytes(respJson));
                ctx.Response.Close();
            }
        });
        var t2 = Task.Run(async () =>
        {
            while (!cts.IsCancellationRequested)
            {
                HttpListenerContext ctx;
                try { ctx = await warmListener.GetContextAsync(); } catch { break; }
                Interlocked.Increment(ref warmHits);
                ctx.Response.StatusCode = 200;
                ctx.Response.ContentType = "application/json";
                await ctx.Response.OutputStream.WriteAsync(Encoding.UTF8.GetBytes("""{"document":{"key":["k1"],"json":{"from":"warm"},"version":{"epoch":1,"position":1}}}"""));
                ctx.Response.Close();
            }
        });

        try
        {
            using var client = new StrataClient(new StrataClientOptions
            {
                BaseUrl = ownerUrl,
                Zone = "az-b",
            });
            await client.GetRoutingAsync();
            // EVENTUAL routes to same-zone az-b warm follower.
            await client.GetAsync(new JsonObject { ["key"] = new JsonArray("k1"), ["consistency"] = "EVENTUAL" });
            if (warmHits != 1)
            {
                throw new Exception($"expected EVENTUAL get to route to az-b warm follower, got warmHits={warmHits}");
            }
            // Non-string consistency must not throw InvalidOperationException (H5).
            await client.GetAsync(new JsonObject { ["key"] = new JsonArray("k1"), ["consistency"] = 2 });
            if (ownerHits != 1)
            {
                throw new Exception($"expected non-eventual get to route to owner, got ownerHits={ownerHits}");
            }
        }
        finally
        {
            cts.Cancel();
            ownerListener.Stop();
            warmListener.Stop();
            await Task.WhenAll(t1, t2);
        }
    }
}
