using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using StrataDb.Client;

internal static class AdminTests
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

            await client.CreateKeyspaceAsync("products", [("sku", "string")], defaultTtlSeconds: 60);
            await client.ApplySchemaAsync(new JsonObject { ["keyspaces"] = new JsonArray() });
            await client.ListKeyspacesAsync();
            await client.DropKeyspaceAsync(gracePeriodSeconds: 60);
            await client.UndropKeyspaceAsync();
            await client.ListConsumersAsync();
            await client.DropConsumerAsync("cg-1", force: true);
            await client.GetIndexAdviceAsync();

            string[] expected =
            [
                "/strata.v1.StrataAdmin/CreateKeyspace",
                "/strata.v1.StrataAdmin/ApplySchema",
                "/strata.v1.StrataAdmin/ListKeyspaces",
                "/strata.v1.StrataAdmin/DropKeyspace",
                "/strata.v1.StrataAdmin/UndropKeyspace",
                "/strata.v1.StrataAdmin/ListConsumers",
                "/strata.v1.StrataAdmin/DropConsumer",
                "/strata.v1.StrataAdmin/GetIndexAdvice",
            ];
            if (!seen.Select(s => s.Path).SequenceEqual(expected))
            {
                throw new InvalidOperationException($"Unexpected admin paths: {string.Join(", ", seen.Select(s => s.Path))}");
            }
            if (seen[1].Body.GetProperty("namespace").GetString() != "retail" ||
                seen[6].Body.GetProperty("consumer_group").GetString() != "cg-1" ||
                !seen[6].Body.GetProperty("force").GetBoolean())
            {
                throw new InvalidOperationException("Admin payload validation failed.");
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
