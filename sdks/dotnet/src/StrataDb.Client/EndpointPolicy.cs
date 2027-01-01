using System.Text;

namespace StrataDb.Client;

/// <summary>
/// Strict HTTP/HTTPS origin endpoint validator enforcing scheme allowlisting, no userinfo/path/query/fragment,
/// no HTTPS-to-HTTP TLS downgrade, and trusted seed-host allowlisting on server-supplied redirects and routes.
/// </summary>
internal sealed class EndpointPolicy
{
    public const int MaxHttpResponseBytes = 16 * 1024 * 1024;

    public static async Task<string> ReadBoundedResponseAsync(
        HttpResponseMessage resp,
        int attempts,
        CancellationToken ct)
    {
        if (resp.Content.Headers.ContentLength is { } declared && declared > MaxHttpResponseBytes)
        {
            throw new StrataException(
                "LimitExceeded",
                $"HTTP response exceeds {MaxHttpResponseBytes} bytes",
                "RESPONSE_TOO_LARGE",
                false,
                attempts);
        }
        await using var stream = await resp.Content.ReadAsStreamAsync(ct);
        using var ms = new MemoryStream();
        var buf = new byte[16 * 1024];
        while (true)
        {
            var n = await stream.ReadAsync(buf, ct);
            if (n == 0) break;
            if (ms.Length + n > MaxHttpResponseBytes)
            {
                throw new StrataException(
                    "LimitExceeded",
                    $"HTTP response exceeds {MaxHttpResponseBytes} bytes",
                    "RESPONSE_TOO_LARGE",
                    false,
                    attempts);
            }
            ms.Write(buf, 0, n);
        }
        return Encoding.UTF8.GetString(ms.GetBuffer(), 0, (int)ms.Length);
    }
    private readonly HashSet<string> _trustedHosts;
    private readonly bool _requireTls;

    public EndpointPolicy(IEnumerable<string> seeds)
    {
        _trustedHosts = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var requireTls = false;
        foreach (var seed in seeds)
        {
            if (TryParseEndpoint(seed, out _, out var scheme, out var host))
            {
                if (scheme == "https")
                {
                    requireTls = true;
                }
                _trustedHosts.Add(host);
                if (host is "localhost" or "127.0.0.1" or "::1")
                {
                    _trustedHosts.Add("localhost");
                    _trustedHosts.Add("127.0.0.1");
                    _trustedHosts.Add("::1");
                }
            }
        }
        _requireTls = requireTls;
    }

    public string? ValidateRouteEndpoint(string? raw)
    {
        if (!TryParseEndpoint(raw, out var normalized, out var scheme, out var host))
        {
            return null;
        }
        if (_requireTls && scheme != "https")
        {
            return null;
        }
        return _trustedHosts.Contains(host) ? normalized : null;
    }

    public static string NormalizeSeedUrl(string raw)
    {
        var trimmed = raw.Trim().TrimEnd('/');
        if (string.IsNullOrEmpty(trimmed))
        {
            throw new StrataException("InvalidArgument", "StrataDB endpoint URL must be non-empty", "INVALID_ENDPOINT");
        }
        var withScheme = trimmed.Contains("://", StringComparison.Ordinal) ? trimmed : "http://" + trimmed;
        if (!TryParseEndpoint(withScheme, out var normalized, out _, out _))
        {
            throw new StrataException("InvalidArgument", $"invalid StrataDB endpoint URL: {raw}", "INVALID_ENDPOINT");
        }
        return normalized;
    }

    public static bool TryParseEndpoint(
        string? raw,
        out string normalized,
        out string scheme,
        out string host)
    {
        normalized = "";
        scheme = "";
        host = "";
        if (string.IsNullOrWhiteSpace(raw))
        {
            return false;
        }
        var trimmed = raw.Trim();
        foreach (var ch in trimmed)
        {
            if (ch <= 0x20 || ch == 0x7f)
            {
                return false;
            }
        }
        if (!Uri.TryCreate(trimmed, UriKind.Absolute, out var uri))
        {
            return false;
        }
        var lowerScheme = uri.Scheme.ToLowerInvariant();
        if (lowerScheme is not ("http" or "https"))
        {
            return false;
        }
        if (!string.IsNullOrEmpty(uri.UserInfo)
            || !string.IsNullOrEmpty(uri.Query)
            || !string.IsNullOrEmpty(uri.Fragment)
            || (uri.AbsolutePath is not ("" or "/"))
            || string.IsNullOrEmpty(uri.Host))
        {
            return false;
        }
        scheme = lowerScheme;
        host = uri.Host.Trim('[', ']').ToLowerInvariant();
        normalized = uri.GetLeftPart(UriPartial.Authority).TrimEnd('/');
        return true;
    }
}
