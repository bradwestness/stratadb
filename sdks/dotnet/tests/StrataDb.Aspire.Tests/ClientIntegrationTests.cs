using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using StrataDb.Client;

namespace StrataDb.Aspire.Tests;

internal static class ClientIntegrationTests
{
    public static async Task RunAllAsync()
    {
        TestConnectionStringParsing();
        await TestAddStrataDbClientAndHealthCheckAsync();
        await TestKeyedClientAndDisabledHealthChecksAsync();
        Console.WriteLine("  [ok] ClientIntegrationTests (3 groups)");
    }

    private static void TestConnectionStringParsing()
    {
        var bare = StrataDbConnectionString.Parse("http://127.0.0.1:8080/");
        Assert.Equal("http://127.0.0.1:8080", bare.Endpoint);
        Assert.Equal(null, bare.Namespace);
        Assert.Equal(null, bare.Keyspace);

        var kv = StrataDbConnectionString.Parse(
            "Endpoint=https://strata.local:8443/;Namespace=commerce;Keyspace=orders;BearerToken=abc==def=");
        Assert.Equal("https://strata.local:8443", kv.Endpoint);
        Assert.Equal("commerce", kv.Namespace);
        Assert.Equal("orders", kv.Keyspace);
        Assert.Equal("abc==def=", kv.BearerToken);

        Assert.Throws<FormatException>(() => StrataDbConnectionString.Parse("Namespace=default;Keyspace=orders"));
        Assert.Throws<FormatException>(() => StrataDbConnectionString.Parse("Endpoint=ftp://bad-scheme:8080"));
        Assert.Throws<FormatException>(() => StrataDbConnectionString.Parse("not-a-valid-segment"));
    }

    private static async Task TestAddStrataDbClientAndHealthCheckAsync()
    {
        await using var stub = new StubGatewayServer();
        stub.Start();

        var builder = Host.CreateEmptyApplicationBuilder(null);
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["ConnectionStrings:products"] =
                $"Endpoint={stub.BaseUrl};Namespace=retail;Keyspace=products;BearerToken=tok-123",
            ["StrataDb:Client:MaxRetries"] = "0",
        });

        builder.AddStrataDbClient("products");
        using var host = builder.Build();

        var client = host.Services.GetRequiredService<StrataClient>();
        var res = await client.PutAsync(new System.Text.Json.Nodes.JsonObject
        {
            ["key"] = new System.Text.Json.Nodes.JsonArray("sku", "1"),
            ["json"] = new System.Text.Json.Nodes.JsonObject { ["title"] = "Lamp" },
        });
        Assert.Equal(1, res.Attempts);
        Assert.Equal("Bearer tok-123", stub.LastAuthHeader);
        Assert.Equal("retail", stub.LastNamespace);
        Assert.Equal("products", stub.LastKeyspace);

        var healthService = host.Services.GetRequiredService<HealthCheckService>();
        var healthy = await healthService.CheckHealthAsync();
        Assert.Equal(HealthStatus.Healthy, healthy.Status);
        Assert.Equal("emu-1", healthy.Entries["StrataDb"].Data["node_id"]?.ToString());

        stub.HealthReady = false;
        var notReady = await healthService.CheckHealthAsync();
        Assert.Equal(HealthStatus.Unhealthy, notReady.Status);

        stub.HealthStatusCode = 503;
        var down = await healthService.CheckHealthAsync();
        Assert.Equal(HealthStatus.Unhealthy, down.Status);
    }

    private static async Task TestKeyedClientAndDisabledHealthChecksAsync()
    {
        await using var stub = new StubGatewayServer();
        stub.Start();

        var builder = Host.CreateEmptyApplicationBuilder(null);
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["ConnectionStrings:analytics"] = $"Endpoint={stub.BaseUrl};Namespace=bi;Keyspace=events",
            ["ConnectionStrings:scratch"] = stub.BaseUrl,
        });

        builder.AddKeyedStrataDbClient("analytics");
        builder.AddKeyedStrataDbClient("scratch", s => s.DisableHealthChecks = true);
        using var host = builder.Build();

        var analytics = host.Services.GetRequiredKeyedService<StrataClient>("analytics");
        var scratch = host.Services.GetRequiredKeyedService<StrataClient>("scratch");
        Assert.True(!ReferenceEquals(analytics, scratch), "keyed clients must be distinct instances");

        await analytics.GetAsync(new System.Text.Json.Nodes.JsonObject
        {
            ["key"] = new System.Text.Json.Nodes.JsonArray("evt", "1"),
        });
        Assert.Equal("bi", stub.LastNamespace);
        Assert.Equal("events", stub.LastKeyspace);

        var healthService = host.Services.GetRequiredService<HealthCheckService>();
        var report = await healthService.CheckHealthAsync();
        Assert.True(report.Entries.ContainsKey("StrataDb_analytics"), "expected keyed health check");
        Assert.True(!report.Entries.ContainsKey("StrataDb_scratch"), "disabled health check should not be registered");
    }

    private sealed class StubGatewayServer : IAsyncDisposable
    {
        private readonly HttpListener _listener = new();
        private readonly CancellationTokenSource _cts = new();
        private Task? _loop;

        public string BaseUrl { get; }
        public string? LastAuthHeader { get; private set; }
        public string? LastNamespace { get; private set; }
        public string? LastKeyspace { get; private set; }
        public int HealthStatusCode { get; set; } = 200;
        public bool HealthReady { get; set; } = true;

        public StubGatewayServer()
        {
            var port = ReservePort();
            BaseUrl = $"http://127.0.0.1:{port}";
            _listener.Prefixes.Add(BaseUrl + "/");
        }

        public void Start()
        {
            _listener.Start();
            _loop = Task.Run(ServeAsync);
        }

        private async Task ServeAsync()
        {
            while (!_cts.IsCancellationRequested)
            {
                HttpListenerContext ctx;
                try
                {
                    ctx = await _listener.GetContextAsync();
                }
                catch when (_cts.IsCancellationRequested)
                {
                    break;
                }
                catch (HttpListenerException)
                {
                    break;
                }

                using var reader = new StreamReader(ctx.Request.InputStream, Encoding.UTF8);
                var body = await reader.ReadToEndAsync();
                LastAuthHeader = ctx.Request.Headers["Authorization"];
                if (!string.IsNullOrWhiteSpace(body))
                {
                    using var doc = JsonDocument.Parse(body);
                    if (doc.RootElement.TryGetProperty("keyspace", out var ks))
                    {
                        LastNamespace = ks.TryGetProperty("namespace", out var n) ? n.GetString() : null;
                        LastKeyspace = ks.TryGetProperty("keyspace", out var k) ? k.GetString() : null;
                    }
                }

                var path = ctx.Request.Url?.AbsolutePath ?? "/";
                var (status, json) = path == "/strata.v1.StrataAdmin/Health"
                    ? (HealthStatusCode,
                        HealthStatusCode == 200
                            ? $"{{\"node_id\":\"emu-1\",\"version\":\"0.2.0\",\"ready\":{(HealthReady ? "true" : "false")}}}"
                            : "{\"code\":\"UNAVAILABLE\",\"message\":\"down\"}")
                    : (200, "{\"ok\":true}");

                var bytes = Encoding.UTF8.GetBytes(json);
                ctx.Response.StatusCode = status;
                ctx.Response.ContentType = "application/json";
                ctx.Response.ContentLength64 = bytes.Length;
                await ctx.Response.OutputStream.WriteAsync(bytes);
                ctx.Response.Close();
            }
        }

        public async ValueTask DisposeAsync()
        {
            _cts.Cancel();
            _listener.Stop();
            _listener.Close();
            if (_loop is not null)
            {
                await _loop;
            }
            _cts.Dispose();
        }

        private static int ReservePort()
        {
            using var socket = new TcpListener(IPAddress.Loopback, 0);
            socket.Start();
            return ((IPEndPoint)socket.LocalEndpoint).Port;
        }
    }
}
