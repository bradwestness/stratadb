using System.Net;
using System.Text;
using System.Text.Json;
using StrataDb.Client;

internal static class FeedProcessorTests
{
    public static async Task RunAllAsync()
    {
        await VerifyAsyncHandlerAwaitedBeforeCheckpointAsync();
        await VerifyAsyncHandlerRetryThenSuccessAsync();
        await VerifyAsyncHandlerStopPolicySkipsCheckpointAsync();
        await VerifyAsyncHandlerCancellationSkipsDeadLetterAndCheckpointAsync();
        await VerifyAsyncHandlerDeadLetterPersistedBeforeCheckpointAsync();
        await VerifyMultiPartitionRoutingFanoutAndSafeCheckpointsAsync();
        await VerifyTruncatedLegacyBatchDoesNotCheckpointIncompletePositionAsync();
    }

    private static async Task VerifyAsyncHandlerAwaitedBeforeCheckpointAsync()
    {
        var events = new List<string>();
        var eventsLock = new object();
        var subscribeBodies = new List<string>();
        var checkpoints = 0;

        await using var server = StartMockFeedServer(
            onSubscribe: body =>
            {
                lock (eventsLock)
                {
                    subscribeBodies.Add(body);
                }
            },
            onCheckpoint: () =>
            {
                Interlocked.Increment(ref checkpoints);
                lock (eventsLock)
                {
                    events.Add("checkpoint");
                }
            });

        using var client = new StrataClient(new StrataClientOptions { BaseUrl = server.BaseUrl });
        var proc = new LiveChangeFeedProcessor(client, "cg_async_order", "default", "products");
        await proc.StartAsync();

        var handlerEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowComplete = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var pollTask = proc.PollAndProcessAsync(async (_, token) =>
        {
            lock (eventsLock)
            {
                events.Add("handler_start");
            }
            handlerEntered.SetResult();
            await allowComplete.Task.WaitAsync(token);
            lock (eventsLock)
            {
                events.Add("handler_done");
            }
        });

        await handlerEntered.Task;
        if (Volatile.Read(ref checkpoints) != 0 || pollTask.IsCompleted)
        {
            throw new Exception("checkpoint must not run before async handler completes");
        }

        allowComplete.SetResult();
        var outcome = await pollTask;

        if (outcome.Processed != 1 || Volatile.Read(ref checkpoints) != 1)
        {
            throw new Exception($"expected processed=1 and checkpoints=1, got {outcome.Processed}/{checkpoints}");
        }

        string[] recorded;
        lock (eventsLock)
        {
            recorded = [.. events];
        }
        if (!recorded.SequenceEqual(["handler_start", "handler_done", "checkpoint"]))
        {
            throw new Exception($"unexpected ordering: [{string.Join(", ", recorded)}]");
        }

        if (subscribeBodies.Count != 1 ||
            !subscribeBodies[0].Contains("\"from_checkpoint\":true", StringComparison.Ordinal) ||
            subscribeBodies[0].Contains("from_beginning", StringComparison.Ordinal))
        {
            throw new Exception($"expected default from_checkpoint=true, got: {subscribeBodies.FirstOrDefault()}");
        }
    }

    private static async Task VerifyAsyncHandlerRetryThenSuccessAsync()
    {
        var checkpoints = 0;
        await using var server = StartMockFeedServer(onCheckpoint: () => Interlocked.Increment(ref checkpoints));
        using var client = new StrataClient(new StrataClientOptions { BaseUrl = server.BaseUrl });
        var proc = new LiveChangeFeedProcessor(client, "cg_async_retry", "default", "products", "DeadLetter", maxAttempts: 3);

        var attempts = 0;
        var outcome = await proc.PollAndProcessAsync(async (_, _) =>
        {
            await Task.Yield();
            if (Interlocked.Increment(ref attempts) == 1)
            {
                throw new InvalidOperationException("transient error");
            }
        });

        if (attempts != 2 || outcome.Processed != 1 || outcome.DeadLettered.Count != 0 || Volatile.Read(ref checkpoints) != 1)
        {
            throw new Exception($"unexpected retry outcome attempts={attempts} processed={outcome.Processed} dl={outcome.DeadLettered.Count} cp={checkpoints}");
        }
    }

    private static async Task VerifyAsyncHandlerStopPolicySkipsCheckpointAsync()
    {
        var checkpoints = 0;
        await using var server = StartMockFeedServer(onCheckpoint: () => Interlocked.Increment(ref checkpoints));
        using var client = new StrataClient(new StrataClientOptions { BaseUrl = server.BaseUrl });
        var proc = new LiveChangeFeedProcessor(client, "cg_async_stop", "default", "products", "Stop", maxAttempts: 2);

        var attempts = 0;
        var threwPoisonStop = false;
        try
        {
            await proc.PollAndProcessAsync(async (_, _) =>
            {
                await Task.Yield();
                Interlocked.Increment(ref attempts);
                throw new InvalidOperationException("permanent failure");
            });
        }
        catch (StrataException ex) when (ex.Kind == "PoisonStop")
        {
            threwPoisonStop = true;
        }

        if (!threwPoisonStop || attempts != 2 || Volatile.Read(ref checkpoints) != 0)
        {
            throw new Exception($"expected PoisonStop after 2 attempts with 0 checkpoints, got stop={threwPoisonStop} attempts={attempts} cp={checkpoints}");
        }
    }

    private static async Task VerifyAsyncHandlerCancellationSkipsDeadLetterAndCheckpointAsync()
    {
        var checkpoints = 0;
        var deadLetters = 0;
        await using var server = StartMockFeedServer(
            onPut: _ => Interlocked.Increment(ref deadLetters),
            onCheckpoint: () => Interlocked.Increment(ref checkpoints));
        using var client = new StrataClient(new StrataClientOptions { BaseUrl = server.BaseUrl });
        var proc = new LiveChangeFeedProcessor(client, "cg_async_cancel", "default", "products", "DeadLetter", maxAttempts: 5);

        using var cts = new CancellationTokenSource();
        var attempts = 0;
        var cancelled = false;
        try
        {
            await proc.PollAndProcessAsync(async (_, token) =>
            {
                Interlocked.Increment(ref attempts);
                cts.Cancel();
                await Task.Delay(Timeout.Infinite, token);
            }, ct: cts.Token);
        }
        catch (OperationCanceledException)
        {
            cancelled = true;
        }

        if (!cancelled || attempts != 1 || Volatile.Read(ref deadLetters) != 0 || Volatile.Read(ref checkpoints) != 0)
        {
            throw new Exception($"expected cancellation with 0 deadletters/checkpoints, got cancelled={cancelled} attempts={attempts} dl={deadLetters} cp={checkpoints}");
        }
    }

    private static async Task VerifyAsyncHandlerDeadLetterPersistedBeforeCheckpointAsync()
    {
        var events = new List<string>();
        var eventsLock = new object();
        await using var server = StartMockFeedServer(
            onPut: body =>
            {
                if (body.Contains("products.deadletter.cg_async_dl", StringComparison.Ordinal))
                {
                    lock (eventsLock)
                    {
                        events.Add("deadletter");
                    }
                }
            },
            onCheckpoint: () =>
            {
                lock (eventsLock)
                {
                    events.Add("checkpoint");
                }
            });

        using var client = new StrataClient(new StrataClientOptions { BaseUrl = server.BaseUrl });
        var proc = new LiveChangeFeedProcessor(client, "cg_async_dl", "default", "products", "DeadLetter", maxAttempts: 2);
        await proc.StartAsync();

        var outcome = await proc.PollAndProcessAsync(async (_, _) =>
        {
            await Task.Yield();
            throw new InvalidOperationException("poison record");
        });

        string[] recorded;
        lock (eventsLock)
        {
            recorded = [.. events];
        }
        if (outcome.Processed != 0 || outcome.DeadLettered.Count != 1 || !recorded.SequenceEqual(["deadletter", "checkpoint"]))
        {
            throw new Exception($"expected deadletter before checkpoint, got processed={outcome.Processed} dl={outcome.DeadLettered.Count} order=[{string.Join(", ", recorded)}]");
        }
    }

    private static async Task VerifyMultiPartitionRoutingFanoutAndSafeCheckpointsAsync()
    {
        var polledPartitions = new List<string>();
        var checkpointed = new Dictionary<string, ulong>();
        var stateLock = new object();

        await using var server = StartMockFeedServer(
            onGetRouting: () => """{"routing_version":2,"partitions":[{"partition_id":"p0_left","sealed":false},{"partition_id":"p0_right","sealed":false},{"partition_id":"p0_old","sealed":true}]}""",
            onSubscribeBody: body =>
            {
                using var doc = JsonDocument.Parse(body);
                var pid = doc.RootElement.TryGetProperty("partition_id", out var pEl) ? pEl.GetString() ?? "" : "";
                lock (stateLock)
                {
                    polledPartitions.Add(pid);
                }
                return pid switch
                {
                    "p0_left" => """{"items":[{"type":"change","cursor":{"partition_id":"p0_left","epoch":1,"position":4},"key":["a"],"kind":"upsert","payload":{}}],"safe_cursors":[{"partition_id":"p0_left","epoch":1,"position":4}]}""",
                    "p0_right" => """{"items":[{"type":"change","cursor":{"partition_id":"p0_right","epoch":1,"position":9},"key":["z"],"kind":"upsert","payload":{}}],"safe_cursors":[{"partition_id":"p0_right","epoch":1,"position":9}]}""",
                    _ => """{"items":[],"safe_cursors":[]}""",
                };
            },
            onCheckpointBody: body =>
            {
                using var doc = JsonDocument.Parse(body);
                lock (stateLock)
                {
                    foreach (var cur in doc.RootElement.GetProperty("cursors").EnumerateArray())
                    {
                        checkpointed[cur.GetProperty("partition_id").GetString() ?? ""] =
                            cur.GetProperty("position").GetUInt64();
                    }
                }
            });

        using var client = new StrataClient(new StrataClientOptions { BaseUrl = server.BaseUrl });
        var proc = new LiveChangeFeedProcessor(client, "cg_split", "default", "products");
        var seenKeys = new List<string>();
        var outcome = await proc.PollAndProcessAsync(
            (rec, _) =>
            {
                seenKeys.Add(rec.Key[0]?.ToString() ?? "");
                return Task.CompletedTask;
            },
            maxItems: 10);

        if (outcome.Processed != 2 || !seenKeys.SequenceEqual(["a", "z"]))
        {
            throw new Exception($"expected both split partitions processed, got {outcome.Processed} [{string.Join(",", seenKeys)}]");
        }
        if (!polledPartitions.SequenceEqual(["p0_left", "p0_right"]))
        {
            throw new Exception($"expected active unsealed partitions polled, got [{string.Join(",", polledPartitions)}]");
        }
        if (checkpointed.GetValueOrDefault("p0_left") != 4UL || checkpointed.GetValueOrDefault("p0_right") != 9UL)
        {
            throw new Exception("expected safe checkpoints for both p0_left (4) and p0_right (9)");
        }
    }

    private static async Task VerifyTruncatedLegacyBatchDoesNotCheckpointIncompletePositionAsync()
    {
        var checkpointed = new List<ulong>();
        var stateLock = new object();

        // Simulate a legacy response truncated at maxItems=3 with pos=4 (1 op) + pos=5 (2 ops, no heartbeat/safe_cursors).
        await using var server = StartMockFeedServer(
            onSubscribeBody: _ => """{"items":[{"type":"change","cursor":{"partition_id":"p0","epoch":1,"position":4},"key":["k1"],"kind":"upsert","payload":{}},{"type":"change","cursor":{"partition_id":"p0","epoch":1,"position":5},"key":["k2"],"kind":"upsert","payload":{}},{"type":"change","cursor":{"partition_id":"p0","epoch":1,"position":5},"key":["k3"],"kind":"upsert","payload":{}}]}""",
            onCheckpointBody: body =>
            {
                using var doc = JsonDocument.Parse(body);
                lock (stateLock)
                {
                    foreach (var cur in doc.RootElement.GetProperty("cursors").EnumerateArray())
                    {
                        checkpointed.Add(cur.GetProperty("position").GetUInt64());
                    }
                }
            });

        using var client = new StrataClient(new StrataClientOptions { BaseUrl = server.BaseUrl });
        var proc = new LiveChangeFeedProcessor(client, "cg_trunc", "default", "products");
        var outcome = await proc.PollAndProcessAsync((_, _) => Task.CompletedTask, maxItems: 3);

        if (outcome.Processed != 3 || !checkpointed.SequenceEqual([4UL]))
        {
            throw new Exception($"expected only strictly completed position 4 checkpointed (never truncated pos 5), got processed={outcome.Processed} cp=[{string.Join(",", checkpointed)}]");
        }
    }

    private static MockFeedServer StartMockFeedServer(
        Action<string>? onSubscribe = null,
        Func<string, string>? onSubscribeBody = null,
        Func<string>? onGetRouting = null,
        Action<string>? onPut = null,
        Action? onCheckpoint = null,
        Action<string>? onCheckpointBody = null)
    {
        using var probe = new System.Net.Sockets.TcpListener(IPAddress.Loopback, 0);
        probe.Start();
        var port = ((IPEndPoint)probe.LocalEndpoint).Port;
        probe.Stop();

        var prefix = $"http://127.0.0.1:{port}/";
        var listener = new HttpListener();
        listener.Prefixes.Add(prefix);
        listener.Start();

        var cts = new CancellationTokenSource();
        var task = Task.Run(async () =>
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
                string resp = "{}";
                switch (path)
                {
                    case "/strata.v1.StrataAdmin/EnsureConsumer":
                        using (var doc = JsonDocument.Parse(body))
                        {
                            var cg = doc.RootElement.GetProperty("consumer_group").GetString() ?? "cg";
                            resp = $$$"""{"consumer_group":"{{{cg}}}","lease_keyspace":"products.leases.{{{cg}}}","deadletter_keyspace":"products.deadletter.{{{cg}}}","created":true,"recreated":false}""";
                        }
                        break;
                    case "/strata.v1.StrataAdmin/GetRouting":
                        resp = onGetRouting?.Invoke() ?? "{}";
                        break;
                    case "/strata.v1.StrataFeed/Subscribe":
                        onSubscribe?.Invoke(body);
                        resp = onSubscribeBody?.Invoke(body)
                            ?? """{"items":[{"type":"change","cursor":{"partition_id":"p0","epoch":1,"position":7},"key":["a"],"kind":"upsert","payload":{"new_json":{"ok":true}}}]}""";
                        break;
                    case "/strata.v1.StrataData/Put":
                        onPut?.Invoke(body);
                        resp = """{"version":{"epoch":1,"position":8},"deduplicated":false}""";
                        break;
                    case "/strata.v1.StrataFeed/Checkpoint":
                        onCheckpoint?.Invoke();
                        onCheckpointBody?.Invoke(body);
                        resp = """{"updated_count":1}""";
                        break;
                }
                var bytes = Encoding.UTF8.GetBytes(resp);
                ctx.Response.StatusCode = 200;
                ctx.Response.ContentType = "application/json";
                ctx.Response.ContentLength64 = bytes.Length;
                await ctx.Response.OutputStream.WriteAsync(bytes);
                ctx.Response.Close();
            }
        });

        return new MockFeedServer(prefix.TrimEnd('/'), listener, cts, task);
    }

    private sealed class MockFeedServer(
        string baseUrl,
        HttpListener listener,
        CancellationTokenSource cts,
        Task task) : IAsyncDisposable
    {
        public string BaseUrl { get; } = baseUrl;

        public async ValueTask DisposeAsync()
        {
            cts.Cancel();
            listener.Stop();
            await task;
            cts.Dispose();
        }
    }
}
