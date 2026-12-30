using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using StrataDb.Client;

internal static class QueryExtTests
{
    public static async Task RunAllAsync()
    {
        var seen = new List<(string Path, JsonElement Body)>();
        var port = ReservePort();
        var baseUrl = $"http://127.0.0.1:{port}";
        using var listener = new HttpListener();
        listener.Prefixes.Add(baseUrl + "/");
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
                var raw = await reader.ReadToEndAsync();
                using var doc = JsonDocument.Parse(string.IsNullOrWhiteSpace(raw) ? "{}" : raw);
                seen.Add((ctx.Request.Url?.AbsolutePath ?? "", doc.RootElement.Clone()));
                var ok = Encoding.UTF8.GetBytes("{\"ok\":true}");
                ctx.Response.StatusCode = 200;
                ctx.Response.ContentType = "application/json";
                ctx.Response.ContentLength64 = ok.Length;
                await ctx.Response.OutputStream.WriteAsync(ok);
                ctx.Response.Close();
            }
        });

        try
        {
            using var client = new StrataClient(new StrataClientOptions
            {
                BaseUrl = baseUrl,
                DefaultNamespace = "retail",
                DefaultKeyspace = "products",
                MaxRetries = 0,
            });

            await client.GetAsOfAsync(new JsonArray("electronics", "sku-1"), 123456789L);
            await client.HistoryAsync(new JsonArray("electronics", "sku-1"), asOfMicros: 200, sinceMicros: 100, limit: 20, reverse: true);
            await client.AggregateAsync(
                new JsonArray("electronics", "*"),
                new JsonArray(new JsonObject { ["alias"] = "n", ["op"] = "COUNT" }),
                groupBy: ["doc.brand"],
                filterCel: "doc.stock > 0",
                includeMetrics: true);
            await client.WatchBatchAsync(
                new JsonArray("electronics", "*"),
                filterCel: "doc.stock <= 5",
                includeInitial: true,
                partitionId: "p0",
                maxItems: 25,
                waitMs: 50);

            string[] expected =
            [
                "/strata.v1.StrataData/Get",
                "/strata.v1.StrataData/History",
                "/strata.v1.StrataData/Aggregate",
                "/strata.v1.StrataFeed/Watch",
            ];
            if (!seen.Select(s => s.Path).SequenceEqual(expected))
            {
                throw new InvalidOperationException($"Unexpected query ext paths: {string.Join(", ", seen.Select(s => s.Path))}");
            }
            if (seen[0].Body.GetProperty("as_of_micros").GetInt64() != 123456789L ||
                !seen[1].Body.GetProperty("reverse").GetBoolean() ||
                seen[2].Body.GetProperty("filter_cel").GetString() != "doc.stock > 0" ||
                !seen[3].Body.GetProperty("include_initial").GetBoolean())
            {
                throw new InvalidOperationException("Query extension payload validation failed.");
            }
        }
        finally
        {
            cts.Cancel();
            listener.Stop();
            await serverTask;
        }
    }

    private static int ReservePort()
    {
        using var socket = new TcpListener(IPAddress.Loopback, 0);
        socket.Start();
        return ((IPEndPoint)socket.LocalEndpoint).Port;
    }
}
