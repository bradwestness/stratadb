using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using Catalog.FeedWorker;
using Catalog.Shared;
using StrataDb.Client;

namespace Catalog.Tests;

internal static class Program
{
    private static async Task Main()
    {
        Console.WriteLine("Running Aspire Catalog example tests...");
        TestCelFilterBuilder();
        await TestFeedWorkerOrderingAndCheckpointResumeAsync();
        await TestReserveCompensationOnCancelAndAmbiguousPutAsync();

        var externalUrl = Environment.GetEnvironmentVariable("STRATA_TEST_URL");
        var useTestcontainers = string.Equals(
            Environment.GetEnvironmentVariable("STRATA_TESTCONTAINERS"),
            "1",
            StringComparison.Ordinal);

        if (!string.IsNullOrWhiteSpace(externalUrl))
        {
            Console.WriteLine($"Running live integration suite against STRATA_TEST_URL={externalUrl}");
            await RunLiveIntegrationSuiteAsync(externalUrl);
        }
        else if (useTestcontainers)
        {
            var image = Environment.GetEnvironmentVariable("STRATA_EMULATOR_IMAGE")
                        ?? StrataEmulatorContainer.DefaultImage;
            Console.WriteLine($"Starting Testcontainers emulator ({image})...");
            await using var emulator = new StrataEmulatorContainer(image);
            await emulator.StartAsync();
            await RunLiveIntegrationSuiteAsync(emulator.HttpBaseUrl);
        }
        else
        {
            Console.WriteLine(
                "  [skip] Live integration suite (set STRATA_TEST_URL=http://127.0.0.1:8080 or STRATA_TESTCONTAINERS=1)");
        }

        Console.WriteLine("All Aspire Catalog example tests passed.");
    }

    private static void TestCelFilterBuilder()
    {
        Assert(CatalogOperations.BuildCelFilter(null, false) is null, "empty filter should be null");
        Assert(CatalogOperations.BuildCelFilter(250, false) == "doc.priceCents <= 25000", "maxPrice CEL mismatch");
        Assert(CatalogOperations.BuildCelFilter(null, true) == "doc.stock > 0", "inStock CEL mismatch");
        Assert(
            CatalogOperations.BuildCelFilter(300, true) == "doc.priceCents <= 30000 && doc.stock > 0",
            "combined CEL mismatch");
        Console.WriteLine("  [ok] CEL filter builder");
    }

    private static async Task TestFeedWorkerOrderingAndCheckpointResumeAsync()
    {
        using var probe = new TcpListener(IPAddress.Loopback, 0);
        probe.Start();
        var port = ((IPEndPoint)probe.LocalEndpoint).Port;
        probe.Stop();

        var prefix = $"http://127.0.0.1:{port}/";
        using var listener = new HttpListener();
        listener.Prefixes.Add(prefix);
        listener.Start();

        var trace = new List<string>();
        var traceLock = new object();
        var subscribeBodies = new List<string>();
        var failHoldPatch = false;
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
                var path = ctx.Request.Url?.AbsolutePath ?? "";
                using var reader = new StreamReader(ctx.Request.InputStream, Encoding.UTF8);
                var body = await reader.ReadToEndAsync();
                var status = 200;
                var resp = "{}";

                switch (path)
                {
                    case "/strata.v1.StrataFeed/Subscribe":
                        lock (traceLock)
                        {
                            subscribeBodies.Add(body);
                        }
                        if (body.Contains("\"holds\"", StringComparison.Ordinal))
                        {
                            resp = """{"items":[{"type":"change","cursor":{"partition_id":"p0","epoch":1,"position":9},"key":["hold-12345678"],"kind":"delete","payload":{"reason":"USER_DELETE","old_json":{"holdId":"hold-12345678","department":"home","category":"kitchen","brand":"brewco","sku":"sku-401","quantity":1,"customer":"alice"}}}]}""";
                        }
                        else
                        {
                            resp = """{"items":[]}""";
                        }
                        break;
                    case "/strata.v1.StrataData/Patch":
                        if (Volatile.Read(ref failHoldPatch))
                        {
                            status = 400;
                            resp = """{"code":"InvalidArgument","reason":"INJECTED_PATCH_ERROR","message":"patch failed"}""";
                        }
                        else
                        {
                            lock (traceLock)
                            {
                                trace.Add("patch_refund");
                            }
                            resp = """{"version":{"epoch":1,"position":10},"deduplicated":false}""";
                        }
                        break;
                    case "/strata.v1.StrataData/Put":
                        lock (traceLock)
                        {
                            trace.Add("put_alert");
                        }
                        resp = """{"version":{"epoch":1,"position":11},"deduplicated":false}""";
                        break;
                    case "/strata.v1.StrataFeed/Checkpoint":
                        lock (traceLock)
                        {
                            trace.Add("checkpoint");
                        }
                        resp = """{"updated_count":1}""";
                        break;
                }

                var bytes = Encoding.UTF8.GetBytes(resp);
                ctx.Response.StatusCode = status;
                ctx.Response.ContentType = "application/json";
                ctx.Response.ContentLength64 = bytes.Length;
                await ctx.Response.OutputStream.WriteAsync(bytes);
                ctx.Response.Close();
            }
        });

        try
        {
            using var client = new StrataClient(new StrataClientOptions { BaseUrl = prefix.TrimEnd('/') });
            var (productProc, holdProc) = CatalogFeedBackgroundService.CreateProcessors(client, maxAttempts: 1);

            await CatalogFeedBackgroundService.PollOnceAsync(client, productProc, holdProc);

            string[] recorded;
            string[] subs;
            lock (traceLock)
            {
                recorded = [.. trace];
                subs = [.. subscribeBodies];
            }
            Assert(
                recorded.SequenceEqual(["patch_refund", "put_alert", "checkpoint"]),
                $"refund and alert must complete before checkpoint, got [{string.Join(", ", recorded)}]");
            Assert(
                subs.Length == 2 && subs.All(s =>
                    s.Contains("\"from_checkpoint\":true", StringComparison.Ordinal) &&
                    !s.Contains("from_beginning", StringComparison.Ordinal)),
                "PollOnceAsync must default to from_checkpoint=true (never from_beginning)");

            // Verify the production CreateProcessors configuration uses Stop policy and does NOT
            // dead-letter or advance the checkpoint when a refund fails.
            lock (traceLock)
            {
                trace.Clear();
            }
            Volatile.Write(ref failHoldPatch, true);
            var threw = false;
            try
            {
                await CatalogFeedBackgroundService.PollOnceAsync(client, productProc, holdProc);
            }
            catch (StrataException ex) when (ex.Kind == "PoisonStop")
            {
                threw = true;
            }
            lock (traceLock)
            {
                recorded = [.. trace];
            }
            Assert(threw && !recorded.Contains("checkpoint"), "failed refund must not advance feed checkpoint");
            Console.WriteLine("  [ok] FeedWorker uses Stop policy, awaits async refund before checkpoint & uses from_checkpoint");
        }
        finally
        {
            cts.Cancel();
            listener.Stop();
            await serverTask;
        }
    }

    private static async Task TestReserveCompensationOnCancelAndAmbiguousPutAsync()
    {
        using var probe = new TcpListener(IPAddress.Loopback, 0);
        probe.Start();
        var port = ((IPEndPoint)probe.LocalEndpoint).Port;
        probe.Stop();

        var prefix = $"http://127.0.0.1:{port}/";
        using var listener = new HttpListener();
        listener.Prefixes.Add(prefix);
        listener.Start();

        var deleteReturnsDeleted = false;
        var cancelDuringPut = false;
        CancellationTokenSource? callerCts = null;
        var refundPatchCount = 0;
        var deleteCallCount = 0;
        var lastRefundIdemKey = "";
        var stateLock = new object();
        using var serverCts = new CancellationTokenSource();

        var serverTask = Task.Run(async () =>
        {
            while (!serverCts.IsCancellationRequested)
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
                var path = ctx.Request.Url?.AbsolutePath ?? "";
                using var reader = new StreamReader(ctx.Request.InputStream, Encoding.UTF8);
                var body = await reader.ReadToEndAsync();
                var status = 200;
                var resp = "{}";

                switch (path)
                {
                    case "/strata.v1.StrataData/Patch":
                        if (body.Contains("refund-hold-", StringComparison.Ordinal))
                        {
                            using var doc = JsonDocument.Parse(body);
                            lock (stateLock)
                            {
                                refundPatchCount++;
                                lastRefundIdemKey = doc.RootElement.GetProperty("idempotency_key").GetString() ?? "";
                            }
                            resp = """{"version":{"epoch":1,"position":20},"deduplicated":false}""";
                        }
                        else
                        {
                            resp = """{"version":{"epoch":1,"position":10},"document":{"key":["home","kitchen","brewco","sku-401"],"json":{"department":"home","category":"kitchen","brand":"brewco","sku":"sku-401","title":"Kettle","priceCents":12900,"stock":0},"version":{"epoch":1,"position":10}},"deduplicated":false}""";
                        }
                        break;
                    case "/strata.v1.StrataData/Put":
                        if (Volatile.Read(ref cancelDuringPut))
                        {
                            callerCts?.Cancel();
                            await Task.Delay(50);
                        }
                        status = 500;
                        resp = """{"code":"Internal","reason":"AMBIGUOUS_PUT","message":"simulated ambiguous hold put"}""";
                        break;
                    case "/strata.v1.StrataData/Delete":
                        var deleted = Volatile.Read(ref deleteReturnsDeleted);
                        lock (stateLock)
                        {
                            deleteCallCount++;
                        }
                        resp = deleted
                            ? """{"deleted":true,"version":{"epoch":1,"position":15}}"""
                            : """{"deleted":false}""";
                        break;
                }

                try
                {
                    var bytes = Encoding.UTF8.GetBytes(resp);
                    ctx.Response.StatusCode = status;
                    ctx.Response.ContentType = "application/json";
                    ctx.Response.ContentLength64 = bytes.Length;
                    await ctx.Response.OutputStream.WriteAsync(bytes);
                    ctx.Response.Close();
                }
                catch
                {
                    // Client may have disconnected on simulated cancellation.
                }
            }
        });

        try
        {
            using var client = new StrataClient(new StrataClientOptions
            {
                BaseUrl = prefix.TrimEnd('/'),
                MaxRetries = 0,
            });

            // Scenario 1: caller cancels ct while holds.PutAsync is in flight and hold was NOT committed.
            Volatile.Write(ref cancelDuringPut, true);
            Volatile.Write(ref deleteReturnsDeleted, false);
            using (callerCts = new CancellationTokenSource())
            {
                var threw = false;
                try
                {
                    await CatalogOperations.ReserveStockAsync(
                        client, "home", "kitchen", "brewco", "sku-401", new ReserveRequest(1, 30, "cancel-buyer"), callerCts.Token);
                }
                catch (OperationCanceledException)
                {
                    threw = true;
                }
                Assert(threw, "expected OperationCanceledException when caller cancels during hold Put");
            }
            lock (stateLock)
            {
                Assert(deleteCallCount == 1, $"expected 1 hold delete check, got {deleteCallCount}");
                Assert(refundPatchCount == 1, $"expected compensation refund despite cancelled ct, got {refundPatchCount}");
                Assert(lastRefundIdemKey.StartsWith("refund-hold-", StringComparison.Ordinal),
                    $"expected unified refund idempotency key, got {lastRefundIdemKey}");
                deleteCallCount = 0;
                refundPatchCount = 0;
            }

            // Scenario 2: ambiguous holds.PutAsync error where hold ACTUALLY committed (Delete returns deleted=true).
            Volatile.Write(ref cancelDuringPut, false);
            Volatile.Write(ref deleteReturnsDeleted, true);
            var threwAmbiguous = false;
            try
            {
                await CatalogOperations.ReserveStockAsync(
                    client, "home", "kitchen", "brewco", "sku-401", new ReserveRequest(1, 30, "ambig-buyer"));
            }
            catch (StrataException)
            {
                threwAmbiguous = true;
            }
            Assert(threwAmbiguous, "expected StrataException on ambiguous hold Put");
            lock (stateLock)
            {
                Assert(deleteCallCount == 1, $"expected 1 hold delete check, got {deleteCallCount}");
                Assert(refundPatchCount == 0,
                    $"must skip direct refund when hold committed (deleted=true), got {refundPatchCount}");
            }
            Console.WriteLine("  [ok] ReserveStockAsync compensates on cancelled ct & avoids double-refund on committed hold");
        }
        finally
        {
            serverCts.Cancel();
            listener.Stop();
            await serverTask;
        }
    }

    private static async Task RunLiveIntegrationSuiteAsync(string baseUrl)
    {
        using var client = new StrataClient(new StrataClientOptions
        {
            BaseUrl = baseUrl,
            DefaultNamespace = CatalogOperations.DefaultNamespace,
            DefaultKeyspace = CatalogOperations.ProductsKeyspace,
        });

        await CatalogOperations.BootstrapSchemaAsync(client);
        await CatalogOperations.SeedSampleProductsAsync(client);

        // 1. Hierarchical wildcard skip-scan + CEL filter.
        var query = await CatalogOperations.QueryProductsAsync(
            client,
            "electronics:*:acoustix:*",
            maxPriceDollars: 250,
            inStockOnly: true);
        Assert(query.Products.Count == 1 && query.Products[0].Sku == "sku-201",
            $"expected only sku-201, got [{string.Join(", ", query.Products.Select(p => p.Sku))}]");

        // 2. Atomic Patch reserve + CEL precondition conflict when stock reaches 0.
        var first = await CatalogOperations.ReserveStockAsync(
            client, "home", "kitchen", "brewco", "sku-401", new ReserveRequest(1, 30, "test-buyer"));
        Assert(first.Reserved && first.Hold is not null && first.RemainingStock == 0,
            "first reservation on sku-401 (stock=1) should succeed with 0 remaining");

        var second = await CatalogOperations.ReserveStockAsync(
            client, "home", "kitchen", "brewco", "sku-401", new ReserveRequest(1, 30, "test-buyer-2"));
        Assert(!second.Reserved, "second reservation on sku-401 must fail precondition");

        // 3. Cancel hold -> tombstone on holds feed -> worker refunds stock and writes alerts.
        var productProcessor = new LiveChangeFeedProcessor(
            client, $"test_prod_{Guid.NewGuid():N}"[..16], CatalogOperations.DefaultNamespace, CatalogOperations.ProductsKeyspace);
        var holdProcessor = new LiveChangeFeedProcessor(
            client, $"test_hold_{Guid.NewGuid():N}"[..16], CatalogOperations.DefaultNamespace, CatalogOperations.HoldsKeyspace);
        await productProcessor.StartAsync("catalog-tests");
        await holdProcessor.StartAsync("catalog-tests");

        var deleted = await CatalogOperations.CancelHoldAsync(client, first.Hold!.HoldId);
        Assert(deleted, "expected hold cancellation to delete active hold");

        var deadline = DateTimeOffset.UtcNow.AddSeconds(5);
        while (DateTimeOffset.UtcNow < deadline)
        {
            await CatalogFeedBackgroundService.PollOnceAsync(client, productProcessor, holdProcessor);

            var sku401 = await client.GetKeyspace<Product>(CatalogOperations.ProductsKeyspace)
                .GetAsync(CatalogOperations.ProductKey("home", "kitchen", "brewco", "sku-401"));
            var alerts = await client.GetKeyspace<CatalogAlert>(CatalogOperations.AlertsKeyspace)
                .ScanAsync("*:*", new ScanOptions { Limit = 100 });

            if (sku401?.Value.Stock == 1 &&
                alerts.Documents.Any(a => a.Value.Kind == "hold-released") &&
                alerts.Documents.Any(a => a.Value.Kind == "low-stock"))
            {
                Console.WriteLine("  [ok] Live integration suite (skip-scan, CEL patch, tombstone refund, alerts)");
                return;
            }
            await Task.Delay(50);
        }

        throw new InvalidOperationException("Timed out waiting for feed-driven stock refund and alerts.");
    }

    private static void Assert(bool condition, string message)
    {
        if (!condition)
        {
            throw new InvalidOperationException($"Assertion failed: {message}");
        }
    }
}
