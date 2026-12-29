using System.Text.Json;
using StrataDb.Client;

namespace StrataDb.Aspire;

/// <summary>Settings used to configure a DI-registered <see cref="StrataClient"/> in .NET Aspire.</summary>
public sealed class StrataDbClientSettings
{
    public string? Endpoint { get; set; }
    public string? DefaultNamespace { get; set; }
    public string? DefaultKeyspace { get; set; }
    public string? BearerToken { get; set; }
    public TokenProvider? TokenProvider { get; set; }
    public TimeSpan? TokenRefreshAhead { get; set; }
    public bool ValidateOnStart { get; set; }
    public IReadOnlyList<string>? PreRegisteredKeyspaces { get; set; }
    public int? MaxRetries { get; set; }
    public TimeSpan? OperationTimeout { get; set; }
    public TimeSpan? AttemptTimeout { get; set; }
    public TimeSpan? Timeout { get; set; }
    public bool DisableHealthChecks { get; set; }
    public JsonSerializerOptions? SerializerOptions { get; set; }

    internal void ApplyConnectionString(string connectionString)
    {
        var parsed = StrataDbConnectionString.Parse(connectionString);
        Endpoint = parsed.Endpoint;
        if (!string.IsNullOrWhiteSpace(parsed.Namespace))
        {
            DefaultNamespace = parsed.Namespace;
        }
        if (!string.IsNullOrWhiteSpace(parsed.Keyspace))
        {
            DefaultKeyspace = parsed.Keyspace;
        }
        if (!string.IsNullOrWhiteSpace(parsed.BearerToken))
        {
            BearerToken = parsed.BearerToken;
        }
    }

    internal StrataClientOptions BuildClientOptions(
        string connectionName,
        Func<StrataClientOptions, StrataClientOptions>? configureOptions)
    {
        if (string.IsNullOrWhiteSpace(Endpoint))
        {
            throw new InvalidOperationException(
                $"StrataDB client endpoint is not configured for connection '{connectionName}'. " +
                $"Configure 'ConnectionStrings:{connectionName}' or set StrataDbClientSettings.Endpoint.");
        }

        var defaults = new StrataClientOptions { BaseUrl = Endpoint };
        var options = defaults with
        {
            DefaultNamespace = string.IsNullOrWhiteSpace(DefaultNamespace) ? defaults.DefaultNamespace : DefaultNamespace,
            DefaultKeyspace = string.IsNullOrWhiteSpace(DefaultKeyspace) ? defaults.DefaultKeyspace : DefaultKeyspace,
            BearerToken = BearerToken,
            TokenProvider = TokenProvider,
            TokenRefreshAhead = TokenRefreshAhead ?? defaults.TokenRefreshAhead,
            ValidateOnStart = ValidateOnStart,
            PreRegisteredKeyspaces = PreRegisteredKeyspaces ?? defaults.PreRegisteredKeyspaces,
            MaxRetries = MaxRetries ?? defaults.MaxRetries,
            OperationTimeout = OperationTimeout ?? defaults.OperationTimeout,
            AttemptTimeout = AttemptTimeout ?? defaults.AttemptTimeout,
            Timeout = Timeout ?? defaults.Timeout,
            SerializerOptions = SerializerOptions,
        };
        return configureOptions is null ? options : configureOptions(options);
    }
}
