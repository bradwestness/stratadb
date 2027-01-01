using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;

namespace Catalog.Tests;

/// <summary>
/// Testcontainers helper wrapping the lightweight in-memory StrataDB emulator image
/// (<c>ghcr.io/bradwestness/stratadb-emulator</c>).
/// </summary>
public sealed class StrataEmulatorContainer : IAsyncDisposable
{
    public const string DefaultImage = "ghcr.io/bradwestness/stratadb-emulator:1.0.0-rc.1";
    public const ushort HttpPort = 8080;
    public const ushort GrpcPort = 7000;

    private readonly IContainer _container;

    public StrataEmulatorContainer(string image = DefaultImage)
    {
        _container = new ContainerBuilder(image)
            .WithPortBinding(HttpPort, assignRandomHostPort: true)
            .WithPortBinding(GrpcPort, assignRandomHostPort: true)
            .WithWaitStrategy(
                Wait.ForUnixContainer()
                    .UntilHttpRequestIsSucceeded(req => req.ForPort(HttpPort).ForPath("/readyz")))
            .Build();
    }

    public string HttpBaseUrl => $"http://{_container.Hostname}:{_container.GetMappedPublicPort(HttpPort)}";

    public string GrpcEndpoint => $"http://{_container.Hostname}:{_container.GetMappedPublicPort(GrpcPort)}";

    public Task StartAsync(CancellationToken ct = default) => _container.StartAsync(ct);

    public ValueTask DisposeAsync() => _container.DisposeAsync();
}
