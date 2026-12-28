namespace StrataDb.Client;

/// <summary>Bearer access token returned by a <see cref="TokenProvider"/> with optional expiry.</summary>
public readonly record struct AccessToken(string Token, DateTimeOffset? ExpiresAt = null);

/// <summary>
/// Async delegate invoked by <see cref="StrataClient"/> to acquire or refresh bearer tokens.
/// When <paramref name="forceRefresh"/> is <c>true</c>, the caller must fetch a fresh token
/// (for example after an HTTP 401 Unauthenticated response).
/// </summary>
public delegate Task<AccessToken> TokenProvider(bool forceRefresh, CancellationToken ct);

/// <summary>
/// Thread-safe single-flight bearer token cache supporting proactive expiry refresh and
/// forced refresh on HTTP 401 Unauthenticated (<c>AC-01</c>..<c>AC-06</c>).
/// </summary>
internal sealed class TokenCache : IDisposable
{
    private readonly string? _staticToken;
    private readonly TokenProvider? _provider;
    private readonly TimeSpan _refreshAhead;
    private readonly SemaphoreSlim _lock = new(1, 1);
    private AccessToken? _cached;

    public TokenCache(string? staticToken, TokenProvider? provider, TimeSpan refreshAhead)
    {
        _staticToken = staticToken;
        _provider = provider;
        _refreshAhead = refreshAhead < TimeSpan.Zero ? TimeSpan.Zero : refreshAhead;
    }

    public bool CanRefresh => _provider is not null;

    public async Task<string?> GetTokenAsync(bool forceRefresh, CancellationToken ct)
    {
        if (_provider is null)
        {
            return _staticToken;
        }
        if (!forceRefresh && _cached is { } existing && !IsExpiring(existing))
        {
            return existing.Token;
        }

        await _lock.WaitAsync(ct);
        try
        {
            if (!forceRefresh && _cached is { } rechecked && !IsExpiring(rechecked))
            {
                return rechecked.Token;
            }
            var fresh = await _provider(forceRefresh, ct);
            if (string.IsNullOrWhiteSpace(fresh.Token))
            {
                throw new StrataException("Unauthenticated", "token provider returned an empty token", "EMPTY_TOKEN");
            }
            _cached = fresh;
            return fresh.Token;
        }
        finally
        {
            _lock.Release();
        }
    }

    private bool IsExpiring(AccessToken token) =>
        token.ExpiresAt is { } exp && exp <= DateTimeOffset.UtcNow.Add(_refreshAhead);

    public void Dispose() => _lock.Dispose();
}
