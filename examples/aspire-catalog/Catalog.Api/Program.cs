using Catalog.Shared;
using StrataDb.Client;

var builder = WebApplication.CreateBuilder(args);

// Registers StrataClient from ConnectionStrings:products plus StrataDbHealthCheck.
builder.AddStrataDbClient("products");

var app = builder.Build();

// Bootstrap keyspace schemas and seed sample products idempotently on startup.
var startupClient = app.Services.GetRequiredService<StrataClient>();
await CatalogOperations.BootstrapSchemaAsync(startupClient);
await CatalogOperations.SeedSampleProductsAsync(startupClient);

app.MapHealthChecks("/health");

app.MapGet("/products", async (
    string? pattern,
    long? maxPrice,
    bool? inStockOnly,
    StrataClient strata,
    CancellationToken ct) =>
{
    var res = await CatalogOperations.QueryProductsAsync(
        strata,
        pattern,
        maxPrice,
        inStockOnly ?? false,
        ct);
    return Results.Ok(res);
});

app.MapGet("/products/{department}/{category}/{brand}/{sku}", async (
    string department,
    string category,
    string brand,
    string sku,
    StrataClient strata,
    CancellationToken ct) =>
{
    var ks = strata.GetKeyspace<Product>(CatalogOperations.ProductsKeyspace);
    var doc = await ks.GetAsync(CatalogOperations.ProductKey(department, category, brand, sku), ct: ct);
    return doc is null ? Results.NotFound() : Results.Ok(doc.Value);
});

app.MapPut("/products/{department}/{category}/{brand}/{sku}", async (
    string department,
    string category,
    string brand,
    string sku,
    Product body,
    StrataClient strata,
    CancellationToken ct) =>
{
    var normalized = body with
    {
        Department = department,
        Category = category,
        Brand = brand,
        Sku = sku,
    };
    var ks = strata.GetKeyspace<Product>(CatalogOperations.ProductsKeyspace);
    var res = await ks.PutAsync(
        CatalogOperations.ProductKey(department, category, brand, sku),
        normalized,
        ct: ct);
    return Results.Ok(new { product = normalized, version = res.Version });
});

app.MapPost("/products/{department}/{category}/{brand}/{sku}/reserve", async (
    string department,
    string category,
    string brand,
    string sku,
    ReserveRequest? body,
    StrataClient strata,
    CancellationToken ct) =>
{
    var outcome = await CatalogOperations.ReserveStockAsync(
        strata,
        department,
        category,
        brand,
        sku,
        body ?? new ReserveRequest(),
        ct);
    return outcome.Reserved ? Results.Ok(outcome) : Results.Conflict(outcome);
});

app.MapGet("/holds", async (StrataClient strata, CancellationToken ct) =>
{
    var ks = strata.GetKeyspace<InventoryHold>(CatalogOperations.HoldsKeyspace);
    var page = await ks.ScanAsync("*", new ScanOptions { Limit = 100 }, ct);
    return Results.Ok(page.Documents.Select(d => d.Value));
});

app.MapDelete("/holds/{holdId}", async (string holdId, StrataClient strata, CancellationToken ct) =>
{
    var deleted = await CatalogOperations.CancelHoldAsync(strata, holdId, ct);
    return deleted ? Results.Ok(new { cancelled = holdId }) : Results.NotFound();
});

app.MapGet("/alerts", async (StrataClient strata, CancellationToken ct) =>
{
    var ks = strata.GetKeyspace<CatalogAlert>(CatalogOperations.AlertsKeyspace);
    var page = await ks.ScanAsync("*:*", new ScanOptions { Limit = 100 }, ct);
    var ordered = page.Documents.Select(d => d.Value).OrderByDescending(a => a.Position);
    return Results.Ok(ordered);
});

app.Run();
