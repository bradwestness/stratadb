namespace StrataDb.Client;

public sealed record FeedRecord(string PartitionId, ulong Position, IReadOnlyList<object> Key, object? Payload);

public sealed record PoisonChange(FeedRecord Record, string Reason, int Attempts, string IdempotencyKey);

public sealed record BatchOutcome(int Processed, IReadOnlyList<PoisonChange> DeadLettered);

/// <summary>Scale-out change-feed processor with single-record poison isolation and DLQ replay.</summary>
public sealed class ChangeFeedProcessor
{
    private readonly string _consumerGroup;
    private readonly string _policy;
    private readonly int _maxAttempts;
    private readonly Action<PoisonChange>? _onPoison;
    private readonly List<PoisonChange> _deadLetters = [];

    public ChangeFeedProcessor(
        string consumerGroup,
        string policy = "DeadLetter",
        int maxAttempts = 5,
        Action<PoisonChange>? onPoison = null)
    {
        _consumerGroup = consumerGroup;
        _policy = policy;
        _maxAttempts = Math.Max(1, maxAttempts);
        _onPoison = onPoison;
    }

    /// <summary>Canonical spec dead-letter idempotency key: <c>dl:{pid}:{position}:{opIndex}</c>.</summary>
    public static string DeadLetterIdempotencyKey(string partitionId, ulong position, int opIndex = 0) =>
        $"dl:{partitionId}:{position}:{opIndex}";

    /// <summary>Legacy overload delegating to canonical <c>dl:{pid}:{position}:0</c>.</summary>
    public static string DeadLetterIdempotencyKey(string consumerGroup, string partitionId, ulong position) =>
        $"dl:{partitionId}:{position}:0";

    public BatchOutcome ProcessBatch(IReadOnlyList<FeedRecord> records, Action<FeedRecord> handler)
    {
        var processed = 0;
        var newlyDead = new List<PoisonChange>();

        foreach (var rec in records)
        {
            Exception? lastErr = null;
            var attempts = 0;
            var succeeded = false;
            for (var attempt = 1; attempt <= _maxAttempts; attempt++)
            {
                attempts = attempt;
                try
                {
                    handler(rec);
                    succeeded = true;
                    processed++;
                    break;
                }
                catch (Exception ex)
                {
                    lastErr = ex;
                    if (ex is StrataException { Kind: "Deserialization" })
                    {
                        break;
                    }
                }
            }
            if (!succeeded)
            {
                RecordPoison(rec, lastErr, attempts, newlyDead);
            }
        }
        return new BatchOutcome(processed, newlyDead);
    }

    public async Task<BatchOutcome> ProcessBatchAsync(
        IReadOnlyList<FeedRecord> records,
        Func<FeedRecord, CancellationToken, Task> handler,
        CancellationToken ct = default)
    {
        var processed = 0;
        var newlyDead = new List<PoisonChange>();

        foreach (var rec in records)
        {
            ct.ThrowIfCancellationRequested();
            Exception? lastErr = null;
            var attempts = 0;
            var succeeded = false;
            for (var attempt = 1; attempt <= _maxAttempts; attempt++)
            {
                ct.ThrowIfCancellationRequested();
                attempts = attempt;
                try
                {
                    await handler(rec, ct);
                    succeeded = true;
                    processed++;
                    break;
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    lastErr = ex;
                    if (ex is StrataException { Kind: "Deserialization" })
                    {
                        break;
                    }
                }
            }
            if (!succeeded)
            {
                RecordPoison(rec, lastErr, attempts, newlyDead);
            }
        }
        return new BatchOutcome(processed, newlyDead);
    }

    private void RecordPoison(
        FeedRecord rec,
        Exception? lastErr,
        int attempts,
        List<PoisonChange> newlyDead)
    {
        var poison = new PoisonChange(
            rec,
            lastErr?.Message ?? "unknown handler error",
            attempts,
            DeadLetterIdempotencyKey(_consumerGroup, rec.PartitionId, rec.Position));
        if (_policy == "Stop")
        {
            throw new StrataException("PoisonStop", poison.Reason, "POISON_STOP", false, poison.Attempts);
        }
        if (_policy == "Handler" && _onPoison is not null)
        {
            _onPoison(poison);
        }
        else
        {
            _deadLetters.Add(poison);
            newlyDead.Add(poison);
        }
    }

    public int ReplayDeadLetters(Action<FeedRecord> handler)
    {
        var remaining = new List<PoisonChange>();
        var replayed = 0;
        foreach (var item in _deadLetters)
        {
            try
            {
                handler(item.Record);
                replayed++;
            }
            catch
            {
                remaining.Add(item);
            }
        }
        _deadLetters.Clear();
        _deadLetters.AddRange(remaining);
        return replayed;
    }

    public IReadOnlyList<PoisonChange> PendingDeadLetters() => _deadLetters.AsReadOnly();
}
