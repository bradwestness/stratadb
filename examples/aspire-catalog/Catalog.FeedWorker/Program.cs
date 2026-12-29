using Catalog.FeedWorker;

var builder = Host.CreateApplicationBuilder(args);

builder.AddStrataDbClient("products");
builder.Services.AddHostedService<CatalogFeedBackgroundService>();

var host = builder.Build();
await host.RunAsync();
