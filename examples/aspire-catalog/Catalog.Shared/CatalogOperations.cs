using System.Text.Json;
using StrataDb.Client;

namespace Catalog.Shared;

/// <summary>
/// Shared StrataDB catalog operations demonstrating hierarchical tuple keys, skip-scan + CEL
/// filters, atomic <c>Patch</c> preconditions, TTL holds, and pull change-feed tombstones.
/// </summary>
public static class CatalogOperations
{
    public const string DefaultNamespace = "default";
    public const string ProductsKeyspace = "products";
    public const string HoldsKeyspace = "holds";
    public const string AlertsKeyspace = "alerts";
    public const long LowStockThreshold = 5;
    public const ulong DefaultHoldTtlSeconds = 30;

    public static StrataKey ProductKey(string department, string category, string brand, string sku) =>
        StrataKey.Of(department, category, brand, sku);

    public static StrataKey HoldKey(string holdId) => StrataKey.Of(holdId);

    /// <summary>Canonical refund idempotency key shared by compensation and change-feed refunds.</summary>
    public static string RefundIdempotencyKey(string holdId) => $"refund-{holdId}";

    /// <summary>Idempotently creates the <c>products</c>, <c>holds</c>, and <c>alerts</c> keyspaces.</summary>
    public static async Task BootstrapSchemaAsync(StrataClient client, CancellationToken ct = default)
    {
        await client.CreateKeyspaceAsync(
            ProductsKeyspace,
            [("department", "string"), ("category", "string"), ("brand", "string"), ("sku", "string")],
            DefaultNamespace,
            ifNotExists: true,
            ct: ct);

        await client.CreateKeyspaceAsync(
            HoldsKeyspace,
            [("hold_id", "string")],
            DefaultNamespace,
            ifNotExists: true,
            defaultTtlSeconds: DefaultHoldTtlSeconds,
            ct: ct);

        await client.CreateKeyspaceAsync(
            AlertsKeyspace,
            [("kind", "string"), ("id", "string")],
            DefaultNamespace,
            ifNotExists: true,
            ct: ct);
    }

    /// <summary>Idempotently seeds realistic products across departments, categories, and brands.</summary>
    public static async Task SeedSampleProductsAsync(StrataClient client, CancellationToken ct = default)
    {
        var ks = client.GetKeyspace<Product>(ProductsKeyspace, DefaultNamespace);
        foreach (var product in SampleProducts)
        {
            var key = ProductKey(product.Department, product.Category, product.Brand, product.Sku);
            try
            {
                await ks.PutAsync(key, product, new PutOptions { IfNotExists = true }, ct);
            }
            catch (StrataException ex) when (ex.Kind == "ConditionFailed")
            {
                // Already seeded.
            }
        }
    }

    /// <summary>Builds a safe CEL predicate from numeric/boolean filter inputs.</summary>
    public static string? BuildCelFilter(long? maxPriceDollars, bool inStockOnly)
    {
        var clauses = new List<string>(2);
        if (maxPriceDollars is > 0 and var dollars)
        {
            clauses.Add($"doc.priceCents <= {dollars * 100L}");
        }
        if (inStockOnly)
        {
            clauses.Add("doc.stock > 0");
        }
        return clauses.Count == 0 ? null : string.Join(" && ", clauses);
    }

    /// <summary>Runs a prefix or wildcard skip-scan over <c>products</c> with optional CEL filtering.</summary>
    public static async Task<CatalogQueryResponse> QueryProductsAsync(
        StrataClient client,
        string? rawPattern,
        long? maxPriceDollars = null,
        bool inStockOnly = false,
        CancellationToken ct = default)
    {
        var pattern = string.IsNullOrWhiteSpace(rawPattern) ? "*:*:*:*" : rawPattern.Trim();
        var cel = BuildCelFilter(maxPriceDollars, inStockOnly);
        var ks = client.GetKeyspace<Product>(ProductsKeyspace, DefaultNamespace);
        var page = await ks.ScanAsync(
            pattern,
            new ScanOptions
            {
                FilterCel = cel,
                Limit = 100,
                IncludeMetrics = true,
            },
            ct);
        return new CatalogQueryResponse(
            pattern,
            cel,
            page.Documents.Select(d => d.Value).ToList(),
            page.Metrics);
    }

    /// <summary>
    /// Atomically decrements stock using <c>Patch</c> with a CEL precondition (<c>doc.stock &gt;= qty</c>)
    /// and writes a TTL-expiring <see cref="InventoryHold"/>.
    /// </summary>
    public static async Task<ReserveOutcome> ReserveStockAsync(
        StrataClient client,
        string department,
        string category,
        string brand,
        string sku,
        ReserveRequest req,
        CancellationToken ct = default)
    {
        if (req.Quantity <= 0)
        {
            return new ReserveOutcome(false, null, null, "Quantity must be positive.");
        }

        var products = client.GetKeyspace<Product>(ProductsKeyspace, DefaultNamespace);
        var key = ProductKey(department, category, brand, sku);
        PatchResult<Product> patchResult;
        try
        {
            patchResult = await products.PatchAsync(
                key,
                [PatchOp.Increment("/stock", -req.Quantity)],
                new PatchOptions
                {
                    PreconditionCel = $"doc.stock >= {req.Quantity}",
                    ReturnDocument = true,
                },
                ct);
        }
        catch (StrataException ex) when (ex.Kind == "ConditionFailed")
        {
            return new ReserveOutcome(false, null, null, $"Insufficient stock for {sku}: {ex.Message}");
        }

        var hold = new InventoryHold(
            $"hold-{Guid.NewGuid():N}"[..13],
            department,
            category,
            brand,
            sku,
            req.Quantity,
            string.IsNullOrWhiteSpace(req.Customer) ? "aspire-demo" : req.Customer);

        var holds = client.GetKeyspace<InventoryHold>(HoldsKeyspace, DefaultNamespace);
        try
        {
            await holds.PutAsync(
                HoldKey(hold.HoldId),
                hold,
                new PutOptions { TtlSeconds = Math.Max(1UL, req.TtlSeconds) },
                ct);
        }
        catch (Exception ex)
        {
            var definitelyNotCommitted = ex is StrataException { OutcomeUnknown: false }
                and not StrataException { Kind: "Timeout" or "Internal" };
            try
            {
                await CompensateFailedHoldAsync(client, hold, definitelyNotCommitted);
            }
            catch
            {
                // Preserve the original hold-creation failure if best-effort compensation fails.
            }
            throw;
        }

        return new ReserveOutcome(true, hold, patchResult.Document?.Value.Stock, null);
    }

    /// <summary>
    /// Compensates a failed hold write using a fresh timeout token (independent of caller
    /// cancellation). Deletes the hold first so an ambiguous commit triggers only the single
    /// feed-driven refund instead of double-refunding.
    /// </summary>
    public static async Task CompensateFailedHoldAsync(
        StrataClient client,
        InventoryHold hold,
        bool definitelyNotCommitted)
    {
        using var compCts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var holds = client.GetKeyspace<InventoryHold>(HoldsKeyspace, DefaultNamespace);
        bool shouldRefund;
        try
        {
            var deleteRes = await holds.DeleteAsync(HoldKey(hold.HoldId), ct: compCts.Token);
            shouldRefund = !deleteRes.Deleted;
        }
        catch
        {
            shouldRefund = definitelyNotCommitted;
        }

        if (shouldRefund)
        {
            await RefundStockIdempotentAsync(client, hold, RefundIdempotencyKey(hold.HoldId), compCts.Token);
        }
    }

    public static async Task<bool> CancelHoldAsync(StrataClient client, string holdId, CancellationToken ct = default)
    {
        var holds = client.GetKeyspace<InventoryHold>(HoldsKeyspace, DefaultNamespace);
        var res = await holds.DeleteAsync(HoldKey(holdId), ct: ct);
        return res.Deleted;
    }

    public static Task RefundStockIdempotentAsync(
        StrataClient client,
        InventoryHold hold,
        string idempotencyKey,
        CancellationToken ct = default)
    {
        var products = client.GetKeyspace<Product>(ProductsKeyspace, DefaultNamespace);
        return products.PatchAsync(
            ProductKey(hold.Department, hold.Category, hold.Brand, hold.Sku),
            [PatchOp.Increment("/stock", hold.Quantity)],
            new PatchOptions { IdempotencyKey = idempotencyKey, ReturnDocument = false },
            ct);
    }

    /// <summary>
    /// Handles a single <c>products</c> change-feed record: writes a <c>low-stock</c> alert when
    /// stock drops to or below <see cref="LowStockThreshold"/>.
    /// </summary>
    public static async Task ProcessProductFeedRecordAsync(
        StrataClient client,
        FeedRecord record,
        CancellationToken ct = default)
    {
        if (record.Payload is not JsonElement payload ||
            payload.ValueKind != JsonValueKind.Object ||
            !payload.TryGetProperty("new_json", out var newJson) ||
            newJson.ValueKind != JsonValueKind.Object)
        {
            return;
        }

        var product = JsonSerializer.Deserialize<Product>(newJson.GetRawText(), client.SerializerOptions);
        if (product is null || product.Stock > LowStockThreshold)
        {
            return;
        }

        var alerts = client.GetKeyspace<CatalogAlert>(AlertsKeyspace, DefaultNamespace);
        var alert = new CatalogAlert(
            "low-stock",
            product.Sku,
            $"{product.Title} is down to {product.Stock} unit(s)",
            record.Position);
        await alerts.PutAsync(StrataKey.Of(alert.Kind, $"{product.Sku}-p{record.Position}"), alert, ct: ct);
    }

    /// <summary>
    /// Handles a single <c>holds</c> change-feed record: on delete or TTL expiry tombstones,
    /// refunds the reserved stock using the previous document (<c>old_json</c>) and records an alert.
    /// </summary>
    public static async Task ProcessHoldFeedRecordAsync(
        StrataClient client,
        FeedRecord record,
        CancellationToken ct = default)
    {
        if (record.Payload is not JsonElement payload ||
            payload.ValueKind != JsonValueKind.Object ||
            !payload.TryGetProperty("reason", out _) ||
            !payload.TryGetProperty("old_json", out var oldJson) ||
            oldJson.ValueKind != JsonValueKind.Object)
        {
            return;
        }

        var hold = JsonSerializer.Deserialize<InventoryHold>(oldJson.GetRawText(), client.SerializerOptions);
        if (hold is null)
        {
            return;
        }

        await RefundStockIdempotentAsync(client, hold, RefundIdempotencyKey(hold.HoldId), ct);
        var alerts = client.GetKeyspace<CatalogAlert>(AlertsKeyspace, DefaultNamespace);
        var alert = new CatalogAlert(
            "hold-released",
            hold.Sku,
            $"Released hold {hold.HoldId} (+{hold.Quantity} unit(s) refunded for {hold.Customer})",
            record.Position);
        await alerts.PutAsync(StrataKey.Of(alert.Kind, $"{hold.HoldId}-p{record.Position}"), alert, ct: ct);
    }

    private static readonly Product[] SampleProducts =
    [
        new("electronics", "audio", "acoustix", "sku-101", "Acoustix Studio Headphones", 29900, 6),
        new("electronics", "audio", "soniq", "sku-102", "Soniq Pocket DAC", 14900, 12),
        new("electronics", "video", "acoustix", "sku-201", "Acoustix 4K Capture Card", 19900, 2),
        new("electronics", "video", "lumina", "sku-202", "Lumina OLED Desk Monitor", 64900, 4),
        new("home", "lighting", "acoustix", "sku-301", "Acoustix Desk Light Bar", 8900, 9),
        new("home", "kitchen", "brewco", "sku-401", "BrewCo Precision Kettle", 12900, 1),
    ];
}
