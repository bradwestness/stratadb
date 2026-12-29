# `StrataDb.Aspire`

.NET Aspire client integration for [StrataDB](https://stratadb.westness.cc). Registers `StrataClient` in dependency injection from Aspire connection strings and wires automatic `IHealthCheck` probing.

## Usage

In your service (`Program.cs`):

```csharp
var builder = WebApplication.CreateBuilder(args);

// Binds ConnectionStrings:products (e.g. "Endpoint=http://localhost:8080;Namespace=default;Keyspace=products")
builder.AddStrataDbClient("products");
```

Inject `StrataClient` anywhere via DI:

```csharp
app.MapGet("/products/{sku}", async (string sku, StrataClient strata, CancellationToken ct) =>
{
    var doc = await strata.GetAsync<Product>(StrataKey.Of("sku", sku), ct: ct);
    return doc is null ? Results.NotFound() : Results.Ok(doc.Value);
});
```

Use `builder.AddKeyedStrataDbClient("analytics")` to register multiple named StrataDB clients.
