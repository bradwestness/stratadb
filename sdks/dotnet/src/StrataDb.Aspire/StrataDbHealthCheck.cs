using System.Text.Json;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using StrataDb.Client;

namespace StrataDb.Aspire;

/// <summary>Health check that probes a StrataDB node via <see cref="StrataClient.HealthAsync"/>.</summary>
public sealed class StrataDbHealthCheck(StrataClient client) : IHealthCheck
{
    private readonly StrataClient _client = client ?? throw new ArgumentNullException(nameof(client));

    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        try
        {
            var result = await _client.HealthAsync(cancellationToken).ConfigureAwait(false);
            var data = new Dictionary<string, object>(StringComparer.Ordinal);
            if (result.Value.ValueKind == JsonValueKind.Object)
            {
                if (result.Value.TryGetProperty("node_id", out var nodeId) && nodeId.ValueKind == JsonValueKind.String)
                {
                    data["node_id"] = nodeId.GetString() ?? string.Empty;
                }
                if (result.Value.TryGetProperty("version", out var version) && version.ValueKind == JsonValueKind.String)
                {
                    data["version"] = version.GetString() ?? string.Empty;
                }
                if (result.Value.TryGetProperty("ready", out var ready) && ready.ValueKind is JsonValueKind.True or JsonValueKind.False)
                {
                    var isReady = ready.GetBoolean();
                    data["ready"] = isReady;
                    if (!isReady)
                    {
                        return HealthCheckResult.Unhealthy("StrataDB node reported ready=false.", data: data);
                    }
                }
            }
            return HealthCheckResult.Healthy("StrataDB is healthy.", data);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            return HealthCheckResult.Unhealthy("StrataDB health check failed.", ex);
        }
    }
}
