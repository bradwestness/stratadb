using System.Text.Json.Nodes;

namespace StrataDb.Client;

/// <summary>
/// Application-level keyspace schema, consumer lifecycle, and index-advice admin extensions for
/// <see cref="StrataClient"/>.
/// </summary>
public static class StrataAdminExtensions
{
    public static Task<CallResult> CreateKeyspaceAsync(
        this StrataClient client,
        JsonObject spec,
        bool ifNotExists = true,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(spec);
        var payload = new JsonObject
        {
            ["spec"] = JsonNode.Parse(spec.ToJsonString())?.AsObject() ?? new JsonObject(),
            ["if_not_exists"] = ifNotExists,
        };
        return client.PostRpcAsync("/strata.v1.StrataAdmin/CreateKeyspace", payload, isWrite: false, ct);
    }

    public static Task<CallResult> CreateKeyspaceAsync(
        this StrataClient client,
        string keyspace,
        IEnumerable<(string Name, string LevelType)> keyLevels,
        string? @namespace = null,
        bool ifNotExists = true,
        ulong? defaultTtlSeconds = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentException.ThrowIfNullOrWhiteSpace(keyspace);
        var levels = new JsonArray();
        foreach (var (name, levelType) in keyLevels)
        {
            levels.Add(new JsonObject { ["name"] = name, ["level_type"] = levelType });
        }
        var spec = new JsonObject
        {
            ["keyspace"] = new JsonObject
            {
                ["namespace"] = @namespace ?? client.DefaultNamespace,
                ["keyspace"] = keyspace,
            },
            ["key_levels"] = levels,
        };
        if (defaultTtlSeconds is { } ttl)
        {
            spec["default_ttl_seconds"] = ttl;
        }
        return client.CreateKeyspaceAsync(spec, ifNotExists, ct);
    }

    public static Task<CallResult> ApplySchemaAsync(
        this StrataClient client,
        JsonObject args,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(args);
        var payload = JsonNode.Parse(args.ToJsonString())?.AsObject() ?? new JsonObject();
        if (!payload.ContainsKey("namespace"))
        {
            payload["namespace"] = client.DefaultNamespace;
        }
        return client.PostRpcAsync("/strata.v1.StrataAdmin/ApplySchema", payload, isWrite: false, ct);
    }

    public static Task<CallResult> ListKeyspacesAsync(
        this StrataClient client,
        string? @namespace = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(client);
        var payload = new JsonObject { ["namespace"] = @namespace ?? client.DefaultNamespace };
        return client.PostRpcAsync("/strata.v1.StrataAdmin/ListKeyspaces", payload, isWrite: false, ct);
    }

    public static Task<CallResult> DropKeyspaceAsync(
        this StrataClient client,
        string? keyspace = null,
        string? @namespace = null,
        ulong? gracePeriodSeconds = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(client);
        var payload = new JsonObject
        {
            ["keyspace"] = new JsonObject
            {
                ["namespace"] = @namespace ?? client.DefaultNamespace,
                ["keyspace"] = keyspace ?? client.DefaultKeyspace,
            },
        };
        if (gracePeriodSeconds is { } grace)
        {
            payload["grace_period_seconds"] = grace;
        }
        return client.PostRpcAsync("/strata.v1.StrataAdmin/DropKeyspace", payload, isWrite: false, ct);
    }

    public static Task<CallResult> UndropKeyspaceAsync(
        this StrataClient client,
        string? keyspace = null,
        string? @namespace = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(client);
        var payload = new JsonObject
        {
            ["keyspace"] = new JsonObject
            {
                ["namespace"] = @namespace ?? client.DefaultNamespace,
                ["keyspace"] = keyspace ?? client.DefaultKeyspace,
            },
        };
        return client.PostRpcAsync("/strata.v1.StrataAdmin/UndropKeyspace", payload, isWrite: false, ct);
    }

    public static Task<CallResult> ListConsumersAsync(
        this StrataClient client,
        string? keyspace = null,
        string? @namespace = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(client);
        var payload = new JsonObject
        {
            ["keyspace"] = new JsonObject
            {
                ["namespace"] = @namespace ?? client.DefaultNamespace,
                ["keyspace"] = keyspace ?? client.DefaultKeyspace,
            },
        };
        return client.PostRpcAsync("/strata.v1.StrataAdmin/ListConsumers", payload, isWrite: false, ct);
    }

    public static Task<CallResult> DropConsumerAsync(
        this StrataClient client,
        string consumerGroup,
        bool force = false,
        string? keyspace = null,
        string? @namespace = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerGroup);
        var payload = new JsonObject
        {
            ["keyspace"] = new JsonObject
            {
                ["namespace"] = @namespace ?? client.DefaultNamespace,
                ["keyspace"] = keyspace ?? client.DefaultKeyspace,
            },
            ["consumer_group"] = consumerGroup,
            ["force"] = force,
        };
        return client.PostRpcAsync("/strata.v1.StrataAdmin/DropConsumer", payload, isWrite: false, ct);
    }

    public static Task<CallResult> GetIndexAdviceAsync(
        this StrataClient client,
        string? keyspace = null,
        string? @namespace = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(client);
        var payload = new JsonObject
        {
            ["keyspace"] = new JsonObject
            {
                ["namespace"] = @namespace ?? client.DefaultNamespace,
                ["keyspace"] = keyspace ?? client.DefaultKeyspace,
            },
        };
        return client.PostRpcAsync("/strata.v1.StrataAdmin/GetIndexAdvice", payload, isWrite: false, ct);
    }

    public static Task<CallResult> SetUpgradeGateAsync(
        this StrataClient client,
        bool paused,
        string reason,
        string targetVersion = "",
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(client);
        var payload = new JsonObject
        {
            ["paused"] = paused,
            ["target_version"] = targetVersion,
            ["reason"] = reason,
        };
        return client.PostRpcAsync("/strata.v1.StrataAdmin/SetUpgradeGate", payload, isWrite: false, ct);
    }

    public static Task<CallResult> GetUpgradeGateAsync(
        this StrataClient client,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(client);
        return client.PostRpcAsync("/strata.v1.StrataAdmin/GetUpgradeGate", new JsonObject(), isWrite: false, ct);
    }
}
