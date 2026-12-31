using System.Text.Json;
using System.Text.Json.Nodes;

namespace StrataDb.Client;

public enum ConsumeMode
{
    KeySticky,
    Unordered,
}

public sealed record LeasedFeedRecord(
    string PartitionId,
    ulong DeliveryId,
    uint OpIndex,
    uint Attempt,
    ulong LeaseExpiresAtMs,
    JsonElement Change);

public sealed record ConsumePullResult(
    IReadOnlyList<LeasedFeedRecord> Records,
    ulong AckedFloor,
    ulong LagEntries,
    ulong InFlight,
    IReadOnlyList<string> SealedChildren);

public sealed record CompetingBatchOutcome(int Processed, int Nacked);

/// <summary>
/// High-level brokerless competing-consumer client (<c>StrataFeed/Consume*</c>) enabling KEDA
/// <c>N &gt;&gt; partitions</c> scaling in <see cref="ConsumeMode.KeySticky"/> (default) or
/// <see cref="ConsumeMode.Unordered"/> mode.
/// </summary>
public sealed class CompetingFeedConsumer
{
    private const int MaxPullRecords = 1024;

    private readonly StrataClient _client;
    private readonly string _namespace;
    private readonly string _keyspace;
    private readonly string _consumerGroup;
    private readonly string _workerId;
    private readonly ConsumeMode _mode;
    private readonly int _maxRecords;
    private readonly uint _visibilityTimeoutMs;
    private readonly uint _maxDeliveryAttempts;
    private readonly SortedSet<string> _activePartitions = new(StringComparer.Ordinal);
    private readonly SortedSet<string> _drainablePartitions = new(StringComparer.Ordinal);
    private readonly HashSet<string> _sealedPartitions = new(StringComparer.Ordinal);

    public CompetingFeedConsumer(
        StrataClient client,
        string consumerGroup,
        string workerId,
        string? @namespace = null,
        string? keyspace = null,
        ConsumeMode mode = ConsumeMode.KeySticky,
        int maxRecords = 32,
        uint visibilityTimeoutMs = 30_000,
        uint maxDeliveryAttempts = 5)
    {
        _client = client ?? throw new ArgumentNullException(nameof(client));
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerGroup);
        ArgumentException.ThrowIfNullOrWhiteSpace(workerId);
        _namespace = string.IsNullOrEmpty(@namespace) ? client.DefaultNamespace : @namespace;
        _keyspace = string.IsNullOrEmpty(keyspace) ? client.DefaultKeyspace : keyspace;
        _consumerGroup = consumerGroup;
        _workerId = workerId;
        _mode = mode;
        _maxRecords = ClampLimit(maxRecords);
        _visibilityTimeoutMs = visibilityTimeoutMs;
        _maxDeliveryAttempts = maxDeliveryAttempts;
    }

    public async Task<IReadOnlyList<string>> DiscoverPartitionsAsync(CancellationToken ct = default)
    {
        var res = await _client.GetRoutingAsync(_namespace, _keyspace, ct).ConfigureAwait(false);
        if (res.Value.ValueKind == JsonValueKind.Object
            && res.Value.TryGetProperty("partitions", out var parts)
            && parts.ValueKind == JsonValueKind.Array)
        {
            foreach (var item in parts.EnumerateArray())
            {
                if (item.ValueKind == JsonValueKind.Object
                    && item.TryGetProperty("partition_id", out var pidEl)
                    && pidEl.ValueKind == JsonValueKind.String)
                {
                    var pid = pidEl.GetString();
                    if (!string.IsNullOrEmpty(pid) && !_sealedPartitions.Contains(pid))
                    {
                        _activePartitions.Add(pid);
                    }
                }
            }
        }
        return _activePartitions.ToList();
    }

    public async Task<ConsumePullResult> PullPartitionAsync(
        string partitionId,
        int? maxRecords = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(partitionId);
        var payload = BasePayload(partitionId);
        payload["mode"] = _mode == ConsumeMode.Unordered ? "UNORDERED" : "KEY_STICKY";
        payload["max_records"] = ClampLimit(maxRecords ?? _maxRecords);
        payload["visibility_timeout_ms"] = _visibilityTimeoutMs;
        payload["max_delivery_attempts"] = _maxDeliveryAttempts;

        var res = await _client
            .PostRpcAsync("/strata.v1.StrataFeed/ConsumePull", payload, isWrite: false, ct)
            .ConfigureAwait(false);
        var val = res.Value;

        var records = new List<LeasedFeedRecord>();
        if (val.ValueKind == JsonValueKind.Object
            && val.TryGetProperty("records", out var arr)
            && arr.ValueKind == JsonValueKind.Array)
        {
            foreach (var el in arr.EnumerateArray())
            {
                if (el.ValueKind != JsonValueKind.Object)
                {
                    continue;
                }
                var change = el.TryGetProperty("change", out var ch) ? ch.Clone() : default;
                records.Add(new LeasedFeedRecord(
                    partitionId,
                    ReadU64(el, "delivery_id"),
                    ClampU32(ReadU64(el, "op_index")),
                    Math.Max(1u, ClampU32(ReadU64(el, "attempt"))),
                    ReadU64(el, "lease_expires_at_ms"),
                    change));
            }
        }

        if (!_sealedPartitions.Contains(partitionId))
        {
            _activePartitions.Add(partitionId);
        }
        if (records.Count > 0)
        {
            _drainablePartitions.Add(partitionId);
        }

        var sealedChildren = new List<string>();
        if (val.ValueKind == JsonValueKind.Object
            && val.TryGetProperty("sealed", out var sealedObj)
            && sealedObj.ValueKind == JsonValueKind.Object)
        {
            _sealedPartitions.Add(partitionId);
            _activePartitions.Remove(partitionId);
            if (sealedObj.TryGetProperty("child_partition_ids", out var children)
                && children.ValueKind == JsonValueKind.Array)
            {
                foreach (var c in children.EnumerateArray())
                {
                    var cid = c.ValueKind == JsonValueKind.String ? c.GetString() : null;
                    if (!string.IsNullOrEmpty(cid))
                    {
                        sealedChildren.Add(cid);
                        if (!_sealedPartitions.Contains(cid))
                        {
                            _activePartitions.Add(cid);
                        }
                    }
                }
            }
        }

        return new ConsumePullResult(
            records,
            ReadU64(val, "acked_floor"),
            ReadU64(val, "lag_entries"),
            ReadU64(val, "in_flight"),
            sealedChildren);
    }

    public async Task<IReadOnlyList<LeasedFeedRecord>> PullAsync(
        int? maxRecords = null,
        CancellationToken ct = default)
    {
        if (_activePartitions.Count == 0)
        {
            await DiscoverPartitionsAsync(ct).ConfigureAwait(false);
        }
        var remaining = ClampLimit(maxRecords ?? _maxRecords);
        var all = new List<LeasedFeedRecord>();
        foreach (var pid in _activePartitions.ToList())
        {
            if (remaining <= 0)
            {
                break;
            }
            try
            {
                var res = await PullPartitionAsync(pid, remaining, ct).ConfigureAwait(false);
                all.AddRange(res.Records);
                remaining -= res.Records.Count;
            }
            catch
            {
                if (all.Count > 0)
                {
                    return all;
                }
                throw;
            }
        }
        return all;
    }

    public async Task<ulong> AckAsync(
        string partitionId,
        IEnumerable<ulong> deliveryIds,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(partitionId);
        ArgumentNullException.ThrowIfNull(deliveryIds);
        var arr = new JsonArray();
        foreach (var id in deliveryIds)
        {
            arr.Add(id);
        }
        if (arr.Count == 0)
        {
            return 0;
        }
        var payload = BasePayload(partitionId);
        payload["delivery_ids"] = arr;
        var res = await _client
            .PostRpcAsync("/strata.v1.StrataFeed/ConsumeAck", payload, isWrite: false, ct)
            .ConfigureAwait(false);
        return ReadU64(res.Value, "acked_count");
    }

    public async Task<string> NackAsync(
        string partitionId,
        ulong deliveryId,
        string reason = "",
        bool terminal = false,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(partitionId);
        var payload = BasePayload(partitionId);
        payload["delivery_id"] = deliveryId;
        payload["reason"] = reason ?? "";
        payload["terminal"] = terminal;
        var res = await _client
            .PostRpcAsync("/strata.v1.StrataFeed/ConsumeNack", payload, isWrite: false, ct)
            .ConfigureAwait(false);
        if (res.Value.ValueKind == JsonValueKind.Object
            && res.Value.TryGetProperty("outcome", out var o)
            && o.ValueKind == JsonValueKind.String)
        {
            return o.GetString() ?? "stale";
        }
        return "stale";
    }

    public async Task<ulong> ExtendLeaseAsync(
        string partitionId,
        IEnumerable<ulong> deliveryIds,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(partitionId);
        ArgumentNullException.ThrowIfNull(deliveryIds);
        var arr = new JsonArray();
        foreach (var id in deliveryIds)
        {
            arr.Add(id);
        }
        if (arr.Count == 0)
        {
            return 0;
        }
        var payload = BasePayload(partitionId);
        payload["delivery_ids"] = arr;
        var res = await _client
            .PostRpcAsync("/strata.v1.StrataFeed/ConsumeExtendLease", payload, isWrite: false, ct)
            .ConfigureAwait(false);
        return ReadU64(res.Value, "extended_count");
    }

    public async Task<ulong> DrainAsync(bool graceful = true, CancellationToken ct = default)
    {
        ulong released = 0;
        var targets = new SortedSet<string>(_activePartitions, StringComparer.Ordinal);
        targets.UnionWith(_drainablePartitions);
        foreach (var pid in targets)
        {
            var payload = BasePayload(pid);
            payload["graceful"] = graceful;
            var res = await _client
                .PostRpcAsync("/strata.v1.StrataFeed/ConsumeRelease", payload, isWrite: false, ct)
                .ConfigureAwait(false);
            released += ReadU64(res.Value, "released_count");
            _drainablePartitions.Remove(pid);
        }
        return released;
    }

    public async Task<CompetingBatchOutcome> PollAndProcessAsync(
        Func<LeasedFeedRecord, Task> handler,
        int? maxRecords = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(handler);
        var records = await PullAsync(maxRecords, ct).ConfigureAwait(false);
        var acks = new Dictionary<string, List<ulong>>(StringComparer.Ordinal);
        int processed = 0;
        int nacked = 0;
        Exception? firstErr = null;
        foreach (var rec in records)
        {
            if (ct.IsCancellationRequested)
            {
                firstErr ??= new OperationCanceledException(ct);
                break;
            }
            try
            {
                await handler(rec).ConfigureAwait(false);
                if (!acks.TryGetValue(rec.PartitionId, out var list))
                {
                    list = new List<ulong>();
                    acks[rec.PartitionId] = list;
                }
                list.Add(rec.DeliveryId);
                processed++;
            }
            catch (OperationCanceledException ex) when (ct.IsCancellationRequested)
            {
                firstErr ??= ex;
                break;
            }
            catch (Exception ex)
            {
                try
                {
                    await NackAsync(rec.PartitionId, rec.DeliveryId, ex.Message, terminal: false, ct)
                        .ConfigureAwait(false);
                }
                catch (Exception nackEx)
                {
                    firstErr ??= nackEx;
                }
                nacked++;
            }
        }
        foreach (var (pid, ids) in acks)
        {
            try
            {
                await AckAsync(pid, ids, ct).ConfigureAwait(false);
            }
            catch (Exception ackEx)
            {
                firstErr ??= ackEx;
            }
        }
        if (firstErr is not null)
        {
            throw firstErr;
        }
        return new CompetingBatchOutcome(processed, nacked);
    }

    private JsonObject BasePayload(string partitionId) => new()
    {
        ["keyspace"] = new JsonObject
        {
            ["namespace"] = _namespace,
            ["keyspace"] = _keyspace,
        },
        ["consumer_group"] = _consumerGroup,
        ["partition_id"] = partitionId,
        ["worker_id"] = _workerId,
    };

    private static int ClampLimit(int limit) => Math.Clamp(limit, 1, MaxPullRecords);

    private static uint ClampU32(ulong v) => v > uint.MaxValue ? uint.MaxValue : (uint)v;

    private static ulong ReadU64(JsonElement obj, string prop)
    {
        if (obj.ValueKind == JsonValueKind.Object
            && obj.TryGetProperty(prop, out var el)
            && el.ValueKind == JsonValueKind.Number
            && el.TryGetUInt64(out var val))
        {
            return val;
        }
        return 0;
    }
}
