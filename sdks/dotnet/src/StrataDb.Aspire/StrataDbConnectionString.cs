namespace StrataDb.Aspire;

/// <summary>Parsed representation of a StrataDB Aspire connection string.</summary>
public sealed record StrataDbConnectionString(
    string Endpoint,
    string? Namespace,
    string? Keyspace,
    string? BearerToken)
{
    /// <summary>
    /// Parses either a bare HTTP/HTTPS URL (e.g. <c>http://localhost:8080</c>) or a
    /// semicolon-delimited connection string (e.g. <c>Endpoint=http://localhost:8080;Namespace=default;Keyspace=products</c>).
    /// </summary>
    public static StrataDbConnectionString Parse(string connectionString)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        var trimmed = connectionString.Trim();

        if (Uri.TryCreate(trimmed, UriKind.Absolute, out var directUri) &&
            IsHttpScheme(directUri))
        {
            return new StrataDbConnectionString(trimmed.TrimEnd('/'), null, null, null);
        }

        string? endpoint = null;
        string? ns = null;
        string? keyspace = null;
        string? bearerToken = null;

        foreach (var rawPart in trimmed.Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            var eq = rawPart.IndexOf('=');
            if (eq <= 0)
            {
                throw new FormatException(
                    "Invalid StrataDB connection string segment; expected 'Key=Value' or an http(s) URL.");
            }
            var key = rawPart[..eq].Trim();
            var value = rawPart[(eq + 1)..].Trim();
            if (value.Length == 0)
            {
                continue;
            }
            if (key.Equals("Endpoint", StringComparison.OrdinalIgnoreCase) ||
                key.Equals("BaseUrl", StringComparison.OrdinalIgnoreCase) ||
                key.Equals("Url", StringComparison.OrdinalIgnoreCase))
            {
                endpoint = value;
            }
            else if (key.Equals("Namespace", StringComparison.OrdinalIgnoreCase) ||
                     key.Equals("DefaultNamespace", StringComparison.OrdinalIgnoreCase))
            {
                ns = value;
            }
            else if (key.Equals("Keyspace", StringComparison.OrdinalIgnoreCase) ||
                     key.Equals("DefaultKeyspace", StringComparison.OrdinalIgnoreCase))
            {
                keyspace = value;
            }
            else if (key.Equals("BearerToken", StringComparison.OrdinalIgnoreCase) ||
                     key.Equals("Token", StringComparison.OrdinalIgnoreCase))
            {
                bearerToken = value;
            }
        }

        if (string.IsNullOrWhiteSpace(endpoint) ||
            !Uri.TryCreate(endpoint, UriKind.Absolute, out var parsedUri) ||
            !IsHttpScheme(parsedUri))
        {
            throw new FormatException(
                "StrataDB connection string must include a valid http:// or https:// Endpoint.");
        }

        return new StrataDbConnectionString(endpoint.TrimEnd('/'), ns, keyspace, bearerToken);
    }

    public override string ToString() =>
        $"StrataDbConnectionString {{ Endpoint = {Endpoint}, Namespace = {Namespace}, Keyspace = {Keyspace}, BearerToken = {(BearerToken is null ? "null" : "<redacted>")} }}";

    private static bool IsHttpScheme(Uri uri) =>
        uri.Scheme.Equals(Uri.UriSchemeHttp, StringComparison.OrdinalIgnoreCase) ||
        uri.Scheme.Equals(Uri.UriSchemeHttps, StringComparison.OrdinalIgnoreCase);
}
