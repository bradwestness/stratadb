using Catalog.Shared;
using StrataDb.Client;

namespace Catalog.FeedWorker;

/// <summary>
/// Background worker tailing StrataDB's pull change feed for both <c>products</c> (low-stock alerts)
/// and <c>holds</c> (automatic stock refund from delete/TTL-expiry tombstones).
/// </summary>
public sealed class CatalogFeedBackgroundService(
    StrataClient client,
    ILogger<CatalogFeedBackgroundService> logger) : BackgroundService
{
    public const string ProductConsumerGroup = "aspire_low_stock";
    public const string HoldConsumerGroup = "aspire_hold_refund";

    public static (LiveChangeFeedProcessor ProductProcessor, LiveChangeFeedProcessor HoldProcessor) CreateProcessors(
        StrataClient client,
        int maxAttempts = 3) =>
    (
        new LiveChangeFeedProcessor(
            client,
            ProductConsumerGroup,
            CatalogOperations.DefaultNamespace,
            CatalogOperations.ProductsKeyspace,
            policy: "Stop",
            maxAttempts: maxAttempts),
        new LiveChangeFeedProcessor(
            client,
            HoldConsumerGroup,
            CatalogOperations.DefaultNamespace,
            CatalogOperations.HoldsKeyspace,
            policy: "Stop",
            maxAttempts: maxAttempts)
    );

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await CatalogOperations.BootstrapSchemaAsync(client, stoppingToken);

        var (productProcessor, holdProcessor) = CreateProcessors(client);

        await productProcessor.StartAsync("aspire-feed-worker", stoppingToken);
        await holdProcessor.StartAsync("aspire-feed-worker", stoppingToken);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                // Always resume from persisted checkpoints; StrataDB starts at position 0 when
                // no checkpoint exists yet and avoids replaying expired-idempotency tombstones on restart.
                await PollOnceAsync(client, productProcessor, holdProcessor, fromBeginning: false, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Change-feed poll failed; retrying shortly");
            }

            try
            {
                await Task.Delay(TimeSpan.FromMilliseconds(300), stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
        }
    }

    public static async Task PollOnceAsync(
        StrataClient client,
        LiveChangeFeedProcessor productProcessor,
        LiveChangeFeedProcessor holdProcessor,
        bool fromBeginning = false,
        CancellationToken ct = default)
    {
        await productProcessor.PollAndProcessAsync(
            (record, token) => CatalogOperations.ProcessProductFeedRecordAsync(client, record, token),
            fromBeginning: fromBeginning,
            maxItems: 64,
            ct: ct);
        await holdProcessor.PollAndProcessAsync(
            (record, token) => CatalogOperations.ProcessHoldFeedRecordAsync(client, record, token),
            fromBeginning: fromBeginning,
            maxItems: 64,
            ct: ct);
    }
}
