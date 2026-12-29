# `StrataDb.Aspire.Hosting`

.NET Aspire AppHost integration for running the lightweight in-memory [StrataDB](https://stratadb.westness.cc) emulator container (`ghcr.io/bradwestness/stratadb-emulator`).

## Usage

In your Aspire AppHost (`Program.cs`):

```csharp
var builder = DistributedApplication.CreateBuilder(args);

var strata = builder.AddStrataDb("strata");
var products = strata.AddKeyspace("products");

builder.AddProject<Projects.MyApi>("api")
    .WithReference(products)
    .WaitFor(strata);

builder.Build().Run();
```

By default, `AddStrataDb` runs completely in memory (`STRATA_IN_MEMORY=true`), exposes HTTP/Connect + Web Inspector (`8080`) and gRPC (`7000`), and wires a `/readyz` HTTP health check. To persist data across restarts, chain `.WithDataVolume()` or `.WithDataBindMount("./strata-data")`.

Pair with `StrataDb.Aspire` in your service project to inject `StrataClient` via `builder.AddStrataDbClient("products")`.
