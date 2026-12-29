var builder = DistributedApplication.CreateBuilder(args);

// Lightweight in-memory StrataDB emulator (ghcr.io/bradwestness/stratadb-emulator).
// Chain .WithDataVolume() to persist across restarts.
var strata = builder.AddStrataDb("strata");
var products = strata.AddKeyspace("products");
var holds = strata.AddKeyspace("holds");
var alerts = strata.AddKeyspace("alerts");

builder.AddProject<Projects.Catalog_Api>("api")
    .WithReference(products)
    .WithReference(holds)
    .WithReference(alerts)
    .WaitFor(strata);

builder.AddProject<Projects.Catalog_FeedWorker>("feed-worker")
    .WithReference(products)
    .WithReference(holds)
    .WithReference(alerts)
    .WaitFor(strata);

builder.Build().Run();
