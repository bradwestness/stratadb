using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using StrataDb.Aspire;
using StrataDb.Client;

namespace Microsoft.Extensions.Hosting;

/// <summary>Extension methods for registering <see cref="StrataClient"/> in .NET Aspire applications.</summary>
public static class StrataDbAspireExtensions
{
    public const string DefaultConfigSectionName = "StrataDb:Client";

    /// <summary>
    /// Registers a singleton <see cref="StrataClient"/> bound to the Aspire connection string
    /// <c>ConnectionStrings:{connectionName}</c> and optional <c>StrataDb:Client</c> configuration.
    /// </summary>
    public static void AddStrataDbClient(
        this IHostApplicationBuilder builder,
        string connectionName,
        Action<StrataDbClientSettings>? configureSettings = null,
        Func<StrataClientOptions, StrataClientOptions>? configureClientOptions = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionName);

        var settings = LoadSettings(builder.Configuration, DefaultConfigSectionName, connectionName, configureSettings);
        var clientOptions = settings.BuildClientOptions(connectionName, configureClientOptions);

        builder.Services.AddSingleton(_ => new StrataClient(clientOptions));
        if (!settings.DisableHealthChecks)
        {
            builder.Services
                .AddHealthChecks()
                .Add(new HealthCheckRegistration(
                    "StrataDb",
                    sp => new StrataDbHealthCheck(sp.GetRequiredService<StrataClient>()),
                    failureStatus: null,
                    tags: null));
        }
    }

    /// <summary>
    /// Registers a keyed singleton <see cref="StrataClient"/> bound to the Aspire connection string
    /// <c>ConnectionStrings:{name}</c> and optional <c>StrataDb:Client:{name}</c> configuration.
    /// </summary>
    public static void AddKeyedStrataDbClient(
        this IHostApplicationBuilder builder,
        string name,
        Action<StrataDbClientSettings>? configureSettings = null,
        Func<StrataClientOptions, StrataClientOptions>? configureClientOptions = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);

        var settings = LoadSettings(
            builder.Configuration,
            $"{DefaultConfigSectionName}:{name}",
            name,
            configureSettings);
        var clientOptions = settings.BuildClientOptions(name, configureClientOptions);

        builder.Services.AddKeyedSingleton(name, (_, _) => new StrataClient(clientOptions));
        if (!settings.DisableHealthChecks)
        {
            builder.Services
                .AddHealthChecks()
                .Add(new HealthCheckRegistration(
                    $"StrataDb_{name}",
                    sp => new StrataDbHealthCheck(sp.GetRequiredKeyedService<StrataClient>(name)),
                    failureStatus: null,
                    tags: null));
        }
    }

    private static StrataDbClientSettings LoadSettings(
        IConfiguration configuration,
        string sectionName,
        string connectionName,
        Action<StrataDbClientSettings>? configureSettings)
    {
        var settings = new StrataDbClientSettings();
        configuration.GetSection(sectionName).Bind(settings);
        if (configuration.GetConnectionString(connectionName) is { Length: > 0 } connStr)
        {
            settings.ApplyConnectionString(connStr);
        }
        configureSettings?.Invoke(settings);
        return settings;
    }
}
