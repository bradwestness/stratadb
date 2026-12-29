using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;

namespace StrataDb.Aspire.Tests;

internal static class HostingTests
{
    public static async Task RunAllAsync()
    {
        await TestDefaultEmulatorResourceAsync();
        await TestCustomPortsAndNodeIdentityAsync();
        await TestDataVolumeAndBindMountSwitchPersistenceAsync();
        await TestKeyspaceResourceAndValidationAsync();
        Console.WriteLine("  [ok] HostingTests (4 groups)");
    }

    private static async Task TestDefaultEmulatorResourceAsync()
    {
        var builder = DistributedApplication.CreateBuilder();
        var strata = builder.AddStrataDb("strata");
        var resource = strata.Resource;

        var image = resource.Annotations.OfType<ContainerImageAnnotation>().Single();
        Assert.Equal(StrataDbContainerImageDefaults.Registry, image.Registry);
        Assert.Equal(StrataDbContainerImageDefaults.Image, image.Image);
        Assert.Equal(StrataDbContainerImageDefaults.Tag, image.Tag);

        var endpoints = resource.Annotations.OfType<EndpointAnnotation>().ToDictionary(e => e.Name);
        Assert.True(endpoints.ContainsKey(StrataDbServerResource.HttpEndpointName), "http endpoint missing");
        Assert.True(endpoints.ContainsKey(StrataDbServerResource.GrpcEndpointName), "grpc endpoint missing");
        Assert.Equal(8080, endpoints["http"].TargetPort);
        Assert.Equal(7000, endpoints["grpc"].TargetPort);

        var healthChecks = resource.Annotations.OfType<HealthCheckAnnotation>().ToList();
        Assert.True(healthChecks.Count >= 1, "expected /readyz HTTP health check annotation");

        var env = await EvaluateEnvironmentAsync(resource);
        Assert.Equal("true", env["STRATA_IN_MEMORY"]);
        Assert.Equal("/data", env["STRATA_DATA_DIR"]);
        Assert.Equal("0.0.0.0:7000", env["STRATA_LISTEN_ADDR"]);
        Assert.Equal("0.0.0.0:8080", env["STRATA_HTTP_ADDR"]);

        Assert.Equal("Endpoint={strata.bindings.http.url}", resource.ConnectionStringExpression.ValueExpression);
    }

    private static async Task TestCustomPortsAndNodeIdentityAsync()
    {
        var builder = DistributedApplication.CreateBuilder();
        var strata = builder.AddStrataDb("strata-custom", httpPort: 18080, grpcPort: 17000)
            .WithNodeIdentity("emu-west", "us-west-2");

        var endpoints = strata.Resource.Annotations.OfType<EndpointAnnotation>().ToDictionary(e => e.Name);
        Assert.Equal(18080, endpoints["http"].Port);
        Assert.Equal(17000, endpoints["grpc"].Port);

        var env = await EvaluateEnvironmentAsync(strata.Resource);
        Assert.Equal("emu-west", env["STRATA_NODE_ID"]);
        Assert.Equal("us-west-2", env["STRATA_ZONE"]);
    }

    private static async Task TestDataVolumeAndBindMountSwitchPersistenceAsync()
    {
        var builder = DistributedApplication.CreateBuilder();
        var vol = builder.AddStrataDb("strata-vol").WithDataVolume("strata-test-data");
        var volEnv = await EvaluateEnvironmentAsync(vol.Resource);
        Assert.Equal("false", volEnv["STRATA_IN_MEMORY"]);
        Assert.Equal("/data", volEnv["STRATA_DATA_DIR"]);
        var mount = vol.Resource.Annotations.OfType<ContainerMountAnnotation>().Single();
        Assert.Equal(ContainerMountType.Volume, mount.Type);
        Assert.Equal("strata-test-data", mount.Source);
        Assert.Equal("/data", mount.Target);

        var bind = builder.AddStrataDb("strata-bind").WithDataBindMount("/tmp/strata-bind-test");
        var bindEnv = await EvaluateEnvironmentAsync(bind.Resource);
        Assert.Equal("false", bindEnv["STRATA_IN_MEMORY"]);
        var bindMount = bind.Resource.Annotations.OfType<ContainerMountAnnotation>().Single();
        Assert.Equal(ContainerMountType.BindMount, bindMount.Type);
        Assert.Equal("/tmp/strata-bind-test", bindMount.Source);
        Assert.Equal("/data", bindMount.Target);

        bind.WithInMemory();
        var memAgain = await EvaluateEnvironmentAsync(bind.Resource);
        Assert.Equal("true", memAgain["STRATA_IN_MEMORY"]);
    }

    private static async Task TestKeyspaceResourceAndValidationAsync()
    {
        var builder = DistributedApplication.CreateBuilder();
        var strata = builder.AddStrataDb("strata");
        var products = strata.AddKeyspace("products");
        var orders = strata.AddKeyspace("orders-ks", keyspaceName: "orders", @namespace: "commerce");

        Assert.Equal("default", products.Resource.Namespace);
        Assert.Equal("products", products.Resource.KeyspaceName);
        Assert.Equal(strata.Resource, products.Resource.Parent);

        Assert.Equal("commerce", orders.Resource.Namespace);
        Assert.Equal("orders", orders.Resource.KeyspaceName);
        Assert.Equal(("commerce", "orders"), strata.Resource.Keyspaces["orders-ks"]);

        Assert.True(
            orders.Resource.ConnectionStringExpression.ValueExpression.Contains(";Namespace=commerce;Keyspace=orders", StringComparison.Ordinal),
            $"unexpected keyspace expression: {orders.Resource.ConnectionStringExpression.ValueExpression}");

        Assert.Throws<ArgumentException>(() => strata.AddKeyspace("bad-semi", keyspaceName: "a;b"));
        Assert.Throws<ArgumentException>(() => strata.AddKeyspace("bad-eq", @namespace: "ns=1"));
        Assert.Throws<ArgumentException>(() => strata.AddKeyspace("bad-ws", keyspaceName: "my space"));

        await Task.CompletedTask;
    }

    private static async Task<Dictionary<string, string>> EvaluateEnvironmentAsync(IResource resource)
    {
        var ctx = new EnvironmentCallbackContext(new DistributedApplicationExecutionContext(DistributedApplicationOperation.Run));
        foreach (var ann in resource.Annotations.OfType<EnvironmentCallbackAnnotation>())
        {
            await ann.Callback(ctx);
        }
        return ctx.EnvironmentVariables.ToDictionary(kv => kv.Key, kv => kv.Value?.ToString() ?? string.Empty);
    }
}
