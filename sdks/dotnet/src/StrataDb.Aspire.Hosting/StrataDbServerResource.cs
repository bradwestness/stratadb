namespace Aspire.Hosting.ApplicationModel;

/// <summary>
/// A .NET Aspire container resource representing a StrataDB emulator node exposing both
/// Connect/HTTP-JSON (<c>8080</c>) and gRPC (<c>7000</c>) endpoints.
/// </summary>
public class StrataDbServerResource(string name)
    : ContainerResource(name), IResourceWithConnectionString, IResourceWithWaitSupport
{
    public const string HttpEndpointName = "http";
    public const string GrpcEndpointName = "grpc";
    public const int DefaultHttpPort = 8080;
    public const int DefaultGrpcPort = 7000;
    public const string DefaultDataPath = "/data";

    private EndpointReference? _httpEndpoint;
    private EndpointReference? _grpcEndpoint;
    private readonly Dictionary<string, (string Namespace, string Keyspace)> _keyspaces = new(StringComparer.Ordinal);

    /// <summary>Connect / HTTP-JSON gateway, SSE feed, Web Inspector, and <c>/readyz</c> endpoint.</summary>
    public EndpointReference HttpEndpoint => _httpEndpoint ??= new(this, HttpEndpointName);

    /// <summary>Native gRPC endpoint (<c>strata.v1.StrataData</c>, <c>StrataFeed</c>, <c>StrataAdmin</c>).</summary>
    public EndpointReference GrpcEndpoint => _grpcEndpoint ??= new(this, GrpcEndpointName);

    /// <summary>Logical keyspaces registered under this server resource.</summary>
    public IReadOnlyDictionary<string, (string Namespace, string Keyspace)> Keyspaces => _keyspaces;

    /// <summary>Connection string expression targeting the HTTP/Connect gateway (<c>Endpoint=http://...</c>).</summary>
    public ReferenceExpression ConnectionStringExpression =>
        ReferenceExpression.Create($"Endpoint={HttpEndpoint.Property(EndpointProperty.Url)}");

    internal void RegisterKeyspace(string resourceName, string @namespace, string keyspaceName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(resourceName);
        _keyspaces[resourceName] = (@namespace, keyspaceName);
    }
}
