using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using StrataDb.Client;

internal static class CompetingTests
{
    public static async Task RunAllAsync()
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
                using var reader = new StreamReader(ctx.Request.InputStream, Encoding.UTF8);
                var reqText = await reader.ReadToEndAsync();
                using var doc = JsonDocument.Parse(reqText);
                var root = doc.RootElement;
                var pid = root.TryGetProperty("partition_id", out var pEl) ? pEl.GetString() ?? "" : "";

                var resp = ctx.Request.Url?.AbsolutePath switch
                {
                    "/strata.v1.StrataAdmin/GetRouting" =>
                        """{"routing_version":1,"partitions":[{"partition_id":"p0"}]}""",
                    "/strata.v1.StrataFeed/ConsumePull" when pid == "p0" =>
                        """{"records":[{"delivery_id":1,"op_index":0,"attempt":1,"lease_expires_at_ms":9000,"change":{"key":["ok"]}},{"delivery_id":2,"op_index":0,"attempt":1,"lease_expires_at_ms":9000,"change":{"key":["bad"]}}],"sealed":{"partition_id":"p0","split_at_position":2,"child_partition_ids":["p1"]},"acked_floor":0,"lag_entries":2,"in_flight":2}""",
                    "/strata.v1.StrataFeed/ConsumePull" =>
                        """{"records":[{"delivery_id":3,"op_index":0,"attempt":1,"lease_expires_at_ms":9000,"change":{"key":["child"]}}],"acked_floor":0,"lag_entries":1,"in_flight":1}""",
                    "/strata.v1.StrataFeed/ConsumeAck" =>
                        """{"acked_count":1,"acked_floor":1,"lag_entries":0}""",
                    "/strata.v1.StrataFeed/ConsumeNack" =>
                        """{"outcome":"requeued","attempts":1}""",
                    "/strata.v1.StrataFeed/ConsumeExtendLease" =>
                        """{"extended_count":1}""",
                    "/strata.v1.StrataFeed/ConsumeRelease" when pid == "p1" =>
                        """{"released_count":1}""",
                    "/strata.v1.StrataFeed/ConsumeRelease" =>
                        """{"released_count":0}""",
                    _ => "{}",
                };

                var bytes = Encoding.UTF8.GetBytes(resp);
                ctx.Response.StatusCode = 200;
                ctx.Response.ContentType = "application/json";
                ctx.Response.ContentLength64 = bytes.Length;
                await ctx.Response.OutputStream.WriteAsync(bytes);
                ctx.Response.Close();
            }
        });

        try
        {
            using var client = new StrataClient(new StrataClientOptions
            {
                BaseUrl = $"http://127.0.0.1:{port}",
            });
            var consumer = new CompetingFeedConsumer(client, "orders", "pod-1");
            var outcome = await consumer.PollAndProcessAsync(rec =>
            {
                if (rec.DeliveryId == 2)
                {
                    throw new InvalidOperationException("boom");
                }
                return Task.CompletedTask;
            });
            if (outcome.Processed != 1 || outcome.Nacked != 1)
            {
                throw new Exception($"Unexpected outcome: {outcome}");
            }

            var childRecs = await consumer.PullAsync(4);
            if (childRecs.Count != 1 || childRecs[0].PartitionId != "p1")
            {
                throw new Exception($"Expected split child p1, got {childRecs.Count}");
            }
            if (await consumer.ExtendLeaseAsync("p1", [3UL]) != 1UL)
            {
                throw new Exception("ExtendLeaseAsync failed");
            }
            if (await consumer.DrainAsync(graceful: true) != 1UL)
            {
                throw new Exception("DrainAsync failed");
            }
        }
        finally
        {
            cts.Cancel();
            listener.Stop();
            await serverTask;
        }
    }
}
