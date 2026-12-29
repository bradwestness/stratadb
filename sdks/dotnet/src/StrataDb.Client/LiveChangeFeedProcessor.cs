using System.Text.Json;
using System.Text.Json.Nodes;

namespace StrataDb.Client;

/// <summary>
/// Live server-backed change-feed processor wiring <c>EnsureConsumer</c>,
/// <c>StrataFeed/Subscribe</c> (with automatic 401 token refresh), single-record poison isolation,
/// <c>{ks}.deadletter.{consumer}</c> persistence (<c>dl:{pid}:{pos}:{op}</c>), and
/// <c>StrataFeed/Checkpoint</c> (<c>specs/client-behavior.md</c> §6).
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

    public async Task<BatchOutcome> PollAndProcessAsync(
        Action<FeedRecord> handler,
        bool fromBeginning = false,
        int maxItems = 100,
        CancellationToken ct = default)
    {
        var subReq = new JsonObject
        {
            ["keyspace"] = new JsonObject { ["namespace"] = _namespace, ["keyspace"] = _keyspace },
            ["consumer_group"] = _consumerGroup,
            ["max_items"] = maxItems,
        };
        if (fromBeginning)
        {
            subReq["from_beginning"] = true;
        }
        else
        {
            subReq["from_checkpoint"] = true;
        }
        var subRes = await _client.SubscribeBatchAsync(subReq, ct);
        var records = new List<FeedRecord>();
        var cursors = new Dictionary<string, (ulong Epoch, ulong Position)>();

        if (subRes.Value.TryGetProperty("items", out var items) && items.ValueKind == JsonValueKind.Array)
        {
            foreach (var item in items.EnumerateArray())
            {
                if (!item.TryGetProperty("type", out var t) || t.GetString() != "change")
                {
                    continue;
                }
                var pid = "";
                var epoch = 1UL;
                var pos = 0UL;
                if (item.TryGetProperty("cursor", out var cur) && cur.ValueKind == JsonValueKind.Object)
                {
                    pid = cur.TryGetProperty("partition_id", out var pEl) ? pEl.GetString() ?? "" : "";
                    epoch = cur.TryGetProperty("epoch", out var eEl) && eEl.TryGetUInt64(out var e) ? e : 1UL;
                    pos = cur.TryGetProperty("position", out var posEl) && posEl.TryGetUInt64(out var p) ? p : 0UL;
                    cursors[pid] = (epoch, pos);
                }
                var key = item.TryGetProperty("key", out var kEl)
                    ? StrataKey.FromJsonElement(kEl).Components
                    : (IReadOnlyList<object>)["<unknown>"];
                var payload = item.TryGetProperty("payload", out var pl) ? pl.Clone() : (object?)null;
                records.Add(new FeedRecord(pid, pos, key, payload));
            }
        }

        var outcome = _inner.ProcessBatch(records, handler);
        foreach (var poison in outcome.DeadLettered)
        {
            await PersistDeadLetterAsync(poison, ct);
        }
        if (cursors.Count > 0)
        {
            var curArr = new JsonArray();
            foreach (var (pid, (epoch, pos)) in cursors)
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
