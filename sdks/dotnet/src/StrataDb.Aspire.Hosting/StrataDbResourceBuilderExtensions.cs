using Aspire.Hosting.ApplicationModel;

namespace Aspire.Hosting;

/// <summary>Extension methods for adding StrataDB emulator resources to a .NET Aspire AppHost.</summary>
public static class StrataDbResourceBuilderExtensions
{
    /// <summary>
    /// Adds a lightweight in-memory StrataDB emulator container resource to the distributed application.
    /// </summary>
    /// <param name="builder">The distributed application builder.</param>
    /// <param name="name">The Aspire resource name (e.g. <c>"strata"</c>).</param>
    /// <param name="httpPort">Optional fixed host port mapped to container HTTP/Connect port <c>8080</c>.</param>
    /// <param name="grpcPort">Optional fixed host port mapped to container gRPC port <c>7000</c>.</param>
    public static IResourceBuilder<StrataDbServerResource> AddStrataDb(
        this IDistributedApplicationBuilder builder,
        [ResourceName] string name,
        int? httpPort = null,
        int? grpcPort = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);

        var resource = new StrataDbServerResource(name);
        return builder.AddResource(resource)
            .WithImage(StrataDbContainerImageDefaults.Image, StrataDbContainerImageDefaults.Tag)
            .WithImageRegistry(StrataDbContainerImageDefaults.Registry)
            .WithHttpEndpoint(
                port: httpPort,
                targetPort: StrataDbServerResource.DefaultHttpPort,
                name: StrataDbServerResource.HttpEndpointName)
            .WithEndpoint(
                port: grpcPort,
                targetPort: StrataDbServerResource.DefaultGrpcPort,
                scheme: "http",
                name: StrataDbServerResource.GrpcEndpointName)
            .WithEnvironment("STRATA_IN_MEMORY", "true")
            .WithEnvironment("STRATA_DATA_DIR", StrataDbServerResource.DefaultDataPath)
            .WithEnvironment("STRATA_LISTEN_ADDR", "0.0.0.0:" + StrataDbServerResource.DefaultGrpcPort)
            .WithEnvironment("STRATA_HTTP_ADDR", "0.0.0.0:" + StrataDbServerResource.DefaultHttpPort)
            .WithHttpHealthCheck("/readyz", endpointName: StrataDbServerResource.HttpEndpointName)
            .WithUrlForEndpoint(
                StrataDbServerResource.HttpEndpointName,
                static url => url.DisplayText = "Web Inspector");
    }

    /// <summary>
    /// Adds a logical StrataDB keyspace resource referencing the parent emulator container so services
    /// can depend on a specific namespace and keyspace via <c>.WithReference(keyspace)</c>.
    /// </summary>
    public static IResourceBuilder<StrataDbKeyspaceResource> AddKeyspace(
        this IResourceBuilder<StrataDbServerResource> builder,
        [ResourceName] string name,
        string? keyspaceName = null,
        string? @namespace = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);

        var resolvedNamespace = string.IsNullOrWhiteSpace(@namespace) ? "default" : @namespace;
        var resolvedKeyspace = string.IsNullOrWhiteSpace(keyspaceName) ? name : keyspaceName;

        var keyspaceResource = new StrataDbKeyspaceResource(
            name,
            resolvedNamespace,
            resolvedKeyspace,
            builder.Resource);
        builder.Resource.RegisterKeyspace(name, resolvedNamespace, resolvedKeyspace);
        return builder.ApplicationBuilder.AddResource(keyspaceResource);
    }

    /// <summary>
    /// Runs the StrataDB emulator purely in memory (the default mode, creating zero files on disk).
    /// </summary>
    public static IResourceBuilder<StrataDbServerResource> WithInMemory(
        this IResourceBuilder<StrataDbServerResource> builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.WithEnvironment("STRATA_IN_MEMORY", "true");
    }

    /// <summary>
    /// Switches the StrataDB emulator to local filesystem persistence backed by a Docker/Podman volume
    /// mounted at <c>/data</c>.
    /// </summary>
    public static IResourceBuilder<StrataDbServerResource> WithDataVolume(
        this IResourceBuilder<StrataDbServerResource> builder,
        string? name = null,
        bool isReadOnly = false)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder
            .WithEnvironment("STRATA_IN_MEMORY", "false")
            .WithEnvironment("STRATA_DATA_DIR", StrataDbServerResource.DefaultDataPath)
            .WithVolume(
                name ?? VolumeNameGenerator.Generate(builder, "data"),
                StrataDbServerResource.DefaultDataPath,
                isReadOnly);
    }

    /// <summary>
    /// Switches the StrataDB emulator to local filesystem persistence backed by a host directory bind mount
    /// at <c>/data</c>.
    /// </summary>
    public static IResourceBuilder<StrataDbServerResource> WithDataBindMount(
        this IResourceBuilder<StrataDbServerResource> builder,
        string source,
        bool isReadOnly = false)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(source);
        return builder
            .WithEnvironment("STRATA_IN_MEMORY", "false")
            .WithEnvironment("STRATA_DATA_DIR", StrataDbServerResource.DefaultDataPath)
            .WithBindMount(source, StrataDbServerResource.DefaultDataPath, isReadOnly);
    }

    /// <summary>Customizes the emulator node identifier and optional availability zone label.</summary>
    public static IResourceBuilder<StrataDbServerResource> WithNodeIdentity(
        this IResourceBuilder<StrataDbServerResource> builder,
        string nodeId,
        string? zone = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(nodeId);
        builder.WithEnvironment("STRATA_NODE_ID", nodeId);
        if (!string.IsNullOrWhiteSpace(zone))
        {
            builder.WithEnvironment("STRATA_ZONE", zone);
        }
        return builder;
    }
}
