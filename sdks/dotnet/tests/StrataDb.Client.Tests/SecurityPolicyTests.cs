using System.Net;
using System.Net.Sockets;
using System.Text;
using StrataDb.Client;

static class SecurityPolicyTests
{
    public static async Task RunAllAsync()
    {
        ExpectInvalid(
            () => new StrataClient(new StrataClientOptions { BaseUrl = "file:///etc/passwd" }),
            "file scheme");
        ExpectInvalid(
            () => new StrataClient(new StrataClientOptions { BaseUrl = "http://user:pass@127.0.0.1:8080" }),
            "userinfo");
        ExpectInvalid(
            () => new StrataClient(new StrataClientOptions { BaseUrl = "https://db.internal:8080/api" }),
            "path");

        // Verify HttpClient does NOT automatically follow HTTP 307 redirects with Bearer credentials.
        var targetPort = ReservePort();
        var redirectPort = ReservePort();
        var targetHits = 0;

        using var targetListener = new HttpListener();
        targetListener.Prefixes.Add($"http://127.0.0.1:{targetPort}/");
        targetListener.Start();

        using var redirectListener = new HttpListener();
        redirectListener.Prefixes.Add($"http://127.0.0.1:{redirectPort}/");
        redirectListener.Start();

        using var cts = new CancellationTokenSource();
        var targetTask = Task.Run(async () =>
        {
            while (!cts.IsCancellationRequested)
            {
                try
                {
                    var ctx = await targetListener.GetContextAsync();
                    Interlocked.Increment(ref targetHits);
                    var bytes = Encoding.UTF8.GetBytes("{}");
                    ctx.Response.StatusCode = 200;
                    ctx.Response.ContentLength64 = bytes.Length;
                    await ctx.Response.OutputStream.WriteAsync(bytes);
                    ctx.Response.Close();
                }
                catch
                {
                    break;
                }
            }
        });

        var redirectTask = Task.Run(async () =>
        {
            while (!cts.IsCancellationRequested)
            {
                try
                {
                    var ctx = await redirectListener.GetContextAsync();
                    ctx.Response.StatusCode = 307;
                    ctx.Response.Headers["Location"] = $"http://127.0.0.1:{targetPort}/leak";
                    ctx.Response.Close();
                }
                catch
                {
                    break;
                }
            }
        });

        try
        {
            using var client = new StrataClient(new StrataClientOptions
            {
                BaseUrl = $"http://127.0.0.1:{redirectPort}",
                BearerToken = "secret-token",
                MaxRetries = 0,
            });
            var threw = false;
            try
            {
                await client.HealthAsync();
            }
            catch (StrataException)
            {
                threw = true;
            }
            if (!threw)
            {
                throw new Exception("FAIL [307 redirect]: expected StrataException");
            }
            if (targetHits != 0)
            {
                throw new Exception($"FAIL [307 redirect]: expected 0 target hits, got {targetHits}");
            }
        }
        finally
        {
            cts.Cancel();
            redirectListener.Stop();
            targetListener.Stop();
            await Task.WhenAll(targetTask, redirectTask);
        }
    }

    private static int ReservePort()
    {
        using var tcp = new TcpListener(IPAddress.Loopback, 0);
        tcp.Start();
        return ((IPEndPoint)tcp.LocalEndpoint).Port;
    }

    private static void ExpectInvalid(Action action, string label)
    {
        try
        {
            action();
        }
        catch (StrataException ex) when (ex.Kind == "InvalidArgument")
        {
            return;
        }
        throw new Exception($"FAIL [{label}]: expected InvalidArgument StrataException");
    }
}
