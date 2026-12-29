using System.Text.Json;
using System.Text.Json.Nodes;

namespace StrataDb.Client;

/// <summary>
/// Live server-backed change-feed processor wiring <c>EnsureConsumer</c>,
/// routing-aware multi-partition <c>StrataFeed/Subscribe</c> (with automatic 401 token refresh),
/// single-record poison isolation, <c>{ks}.deadletter.{consumer}</c> persistence
/// (<c>dl:{pid}:{pos}:{op}</c>), and batch-boundary-safe <c>StrataFeed/Checkpoint</c>
/// (<c>specs/client-behavior.md</c> §6).
/// </summary>
public sealed class LiveChangeFeedProcessor
{
    private readonly StrataClient _client;
    private readonly string _namespace;
    private readonly string _keyspace;
    private readonly string _consumerGroup;
    private readonly ChangeFeedProcessor _inner;
    private string? _deadLetterKeyspace;

    public LiveChangeFeedProcessor(
        StrataClient client,
        string consumerGroup,
        string @namespace = "default",
        string keyspace = "default",
        string policy = "DeadLetter",
        int maxAttempts = 5,
        Action<PoisonChange>? onPoison = null)
    {
        _client = client;
        _namespace = @namespace;
        _keyspace = keyspace;
        _consumerGroup = consumerGroup;
        _inner = new ChangeFeedProcessor(consumerGroup, policy, maxAttempts, onPoison);
    }

    public async Task<CallResult> StartAsync(string principal = "dotnet-sdk", CancellationToken ct = default)
    {
        var res = await _client.EnsureConsumerAsync(_consumerGroup, principal, _namespace, _keyspace, ct);
        if (res.Value.TryGetProperty("deadletter_keyspace", out var dl) && dl.ValueKind == JsonValueKind.String)
        {
            _deadLetterKeyspace = dl.GetString();
        }
        return res;
    }

    public Task<BatchOutcome> PollAndProcessAsync(
        Action<FeedRecord> handler,
        bool fromBeginning = false,
        int maxItems = 100,
        CancellationToken ct = default) =>
        PollAndProcessAsync(
            (rec, _) =>
            {
                handler(rec);
                return Task.CompletedTask;
            },
            fromBeginning,
            maxItems,
            ct);

    public async Task<BatchOutcome> PollAndProcessAsync(
        Func<FeedRecord, CancellationToken, Task> handler,
        bool fromBeginning = false,
        int maxItems = 100,
        CancellationToken ct = default)
    {
        var effectiveMax = Math.Max(1, maxItems);
        var partitions = await DiscoverActivePartitionsAsync(ct);
        var totalProcessed = 0;
        var totalDeadLettered = new List<PoisonChange>();

        foreach (var partitionId in partitions)
        {
            var partOutcome = await PollPartitionAsync(partitionId, handler, fromBeginning, effectiveMax, ct);
            totalProcessed += partOutcome.Processed;
            if (partOutcome.DeadLettered.Count > 0)
            {
                totalDeadLettered.AddRange(partOutcome.DeadLettered);
            }
        }

        return new BatchOutcome(totalProcessed, totalDeadLettered);
    }

    private async Task<IReadOnlyList<string?>> DiscoverActivePartitionsAsync(CancellationToken ct)
    {
        try
        {
            var res = await _client.GetRoutingAsync(_namespace, _keyspace, ct);
            var ids = ExtractActivePartitionIds(res.Value);
            return ids.Count > 0 ? ids : [null];
        }
        catch (StrataException ex) when (ex.Kind is "DocumentNotFound" or "Unimplemented")
        {
            return [null];
        }
    }

    private static List<string?> ExtractActivePartitionIds(JsonElement routing)
    {
        var result = new List<string?>();
        if (!routing.TryGetProperty("partitions", out var parts) || parts.ValueKind != JsonValueKind.Array)
        {
            return result;
        }
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var part in parts.EnumerateArray())
        {
            if (part.TryGetProperty("sealed", out var sEl) && sEl.ValueKind == JsonValueKind.True)
            {
                continue;
            }
            if (part.TryGetProperty("partition_id", out var pidEl) && pidEl.ValueKind == JsonValueKind.String)
            {
                var pid = pidEl.GetString();
                if (!string.IsNullOrEmpty(pid) && seen.Add(pid))
                {
                    result.Add(pid);
                }
            }
        }
        return result;
    }

    private async Task<BatchOutcome> PollPartitionAsync(
        string? partitionId,
        Func<FeedRecord, CancellationToken, Task> handler,
        bool fromBeginning,
        int maxItems,
        CancellationToken ct)
    {
        var subReq = new JsonObject
        {
            ["keyspace"] = new JsonObject { ["namespace"] = _namespace, ["keyspace"] = _keyspace },
            ["consumer_group"] = _consumerGroup,
            ["max_items"] = maxItems,
        };
        if (!string.IsNullOrEmpty(partitionId))
        {
            subReq["partition_id"] = partitionId;
        }
        if (fromBeginning)
        {
            subReq["from_beginning"] = true;
        }
        else
        {
            subReq["from_checkpoint"] = true;
        }

        var subRes = await _client.SubscribeBatchAsync(subReq, ct);
        var (records, safeCursors) = ParseSubscribeResponse(subRes.Value, partitionId, maxItems);

        var outcome = await _inner.ProcessBatchAsync(records, handler, ct);
        foreach (var poison in outcome.DeadLettered)
        {
            await PersistDeadLetterAsync(poison, ct);
        }
        if (safeCursors.Count > 0)
        {
            var curArr = new JsonArray();
            foreach (var (pid, (epoch, pos)) in safeCursors)
            {
                curArr.Add(new JsonObject { ["partition_id"] = pid, ["epoch"] = epoch, ["position"] = pos });
            }
            await _client.CheckpointAsync(
                new JsonObject
                {
                    ["keyspace"] = new JsonObject { ["namespace"] = _namespace, ["keyspace"] = _keyspace },
                    ["consumer_group"] = _consumerGroup,
                    ["cursors"] = curArr,
                },
                ct);
        }
        return outcome;
    }

    private static (List<FeedRecord> Records, Dictionary<string, (ulong Epoch, ulong Position)> SafeCursors)
        ParseSubscribeResponse(JsonElement body, string? fallbackPartitionId, int maxItems)
    {
        var records = new List<FeedRecord>();
        var pending = new Dictionary<string, (ulong Epoch, ulong Position)>(StringComparer.Ordinal);
        var inferredSafe = new Dictionary<string, (ulong Epoch, ulong Position)>(StringComparer.Ordinal);

        if (body.TryGetProperty("items", out var items) && items.ValueKind == JsonValueKind.Array)
        {
            foreach (var item in items.EnumerateArray())
            {
                var itemType = item.TryGetProperty("type", out var tEl) ? tEl.GetString() : null;
                if (itemType == "change")
                {
                    var (pid, epoch, pos) = ReadCursor(item, fallbackPartitionId ?? "");
                    if (!string.IsNullOrEmpty(pid))
                    {
                        if (pending.TryGetValue(pid, out var prev) && pos > prev.Position)
                        {
                            inferredSafe[pid] = prev;
                        }
                        pending[pid] = (NormalizeEpoch(epoch, pos), pos);
                    }
                    var key = item.TryGetProperty("key", out var kEl)
                        ? StrataKey.FromJsonElement(kEl).Components
                        : (IReadOnlyList<object>)["<unknown>"];
                    var payload = item.TryGetProperty("payload", out var pl) ? pl.Clone() : (object?)null;
                    records.Add(new FeedRecord(pid, pos, key, payload));
                }
                else if (itemType == "heartbeat")
                {
                    var (pid, _, pos) = ReadCursor(item, fallbackPartitionId ?? "");
                    if (!string.IsNullOrEmpty(pid) && pending.TryGetValue(pid, out var prev) && pos >= prev.Position)
                    {
                        inferredSafe[pid] = prev;
                        pending.Remove(pid);
                    }
                }
                else if (itemType == "sealed")
                {
                    var pid = item.TryGetProperty("partition_id", out var pEl) ? pEl.GetString() ?? "" : "";
                    if (!string.IsNullOrEmpty(pid) && pending.Remove(pid, out var prev))
                    {
                        inferredSafe[pid] = prev;
                    }
                }
            }
        }

        if (body.TryGetProperty("safe_cursors", out var explicitSafe) && explicitSafe.ValueKind == JsonValueKind.Array)
        {
            var serverSafe = new Dictionary<string, (ulong Epoch, ulong Position)>(StringComparer.Ordinal);
            foreach (var cur in explicitSafe.EnumerateArray())
            {
                var pid = cur.TryGetProperty("partition_id", out var pEl) ? pEl.GetString() ?? "" : "";
                if (string.IsNullOrEmpty(pid))
                {
                    continue;
                }
                var epoch = cur.TryGetProperty("epoch", out var eEl) && eEl.TryGetUInt64(out var e) ? e : 1UL;
                var pos = cur.TryGetProperty("position", out var posEl) && posEl.TryGetUInt64(out var p) ? p : 0UL;
                serverSafe[pid] = (NormalizeEpoch(epoch, pos), pos);
            }
            return (records, serverSafe);
        }

        // Legacy/mock server without explicit safe_cursors: only promote trailing pending
        // positions when the batch was not truncated at maxItems.
        if (records.Count < maxItems)
        {
            foreach (var (pid, cur) in pending)
            {
                inferredSafe[pid] = cur;
            }
        }
        return (records, inferredSafe);
    }

    private static (string PartitionId, ulong Epoch, ulong Position) ReadCursor(JsonElement item, string fallbackPid)
    {
        var pid = fallbackPid;
        var epoch = 1UL;
        var pos = 0UL;
        if (item.TryGetProperty("cursor", out var cur) && cur.ValueKind == JsonValueKind.Object)
        {
            if (cur.TryGetProperty("partition_id", out var pEl) && pEl.ValueKind == JsonValueKind.String)
            {
                var s = pEl.GetString();
                if (!string.IsNullOrEmpty(s))
                {
                    pid = s;
                }
            }
            if (cur.TryGetProperty("epoch", out var eEl) && eEl.TryGetUInt64(out var e))
            {
                epoch = e;
            }
            if (cur.TryGetProperty("position", out var posEl) && posEl.TryGetUInt64(out var p))
            {
                pos = p;
            }
        }
        return (pid, epoch, pos);
    }

    private static ulong NormalizeEpoch(ulong epoch, ulong position) =>
        position == 0 ? 0UL : Math.Max(1UL, epoch);

    public Task<CallResult> PersistDeadLetterAsync(PoisonChange poison, CancellationToken ct = default)
    {
        var dlKs = _deadLetterKeyspace ?? $"{_keyspace}.deadletter.{_consumerGroup}";
        var req = new JsonObject
        {
            ["keyspace"] = new JsonObject { ["namespace"] = _namespace, ["keyspace"] = dlKs },
            ["key"] = new JsonArray(poison.Record.PartitionId, JsonValue.Create(poison.Record.Position), 0),
            ["json"] = new JsonObject
            {
                ["partitionId"] = poison.Record.PartitionId,
                ["position"] = poison.Record.Position,
                ["reason"] = poison.Reason,
                ["attempts"] = poison.Attempts,
                ["idempotencyKey"] = poison.IdempotencyKey,
            },
            ["idempotency_key"] = poison.IdempotencyKey,
        };
        return _client.PutAsync(req, ct);
    }
}
