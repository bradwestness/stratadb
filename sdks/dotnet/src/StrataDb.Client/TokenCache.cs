namespace StrataDb.Client;

/// <summary>Bearer access token returned by a <see cref="TokenProvider"/> with optional expiry.</summary>
public readonly record struct AccessToken(string Token, DateTimeOffset? ExpiresAt = null)
{
    public override string ToString() => $"AccessToken {{ Token = <redacted>, ExpiresAt = {ExpiresAt} }}";
}

/// <summary>
/// Async delegate invoked by <see cref="StrataClient"/> to acquire or refresh bearer tokens.
/// When <paramref name="forceRefresh"/> is <c>true</c>, the caller must fetch a fresh token
/// (for example after an HTTP 401 Unauthenticated response).
/// </summary>
public delegate Task<AccessToken> TokenProvider(bool forceRefresh, CancellationToken ct);

/// <summary>
/// Thread-safe single-flight bearer token cache supporting proactive expiry refresh (5 min default),
/// concurrent 401 coalescing (<see cref="RefreshIfMatchesAsync"/>), pre-await stale eviction, and
/// strict visible-ASCII bearer header validation (<c>AC-01</c>..<c>AC-06</c>).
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
        if (staticToken is not null)
        {
            ValidateToken(staticToken);
        }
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
            if (forceRefresh)
            {
                _cached = null;
            }
            return await FetchAndCacheLockedAsync(forceRefresh, ct);
        }
        finally
        {
            _lock.Release();
        }
    }

    /// <summary>
    /// Single-flight coalesced forced refresh after HTTP 401: if another caller already rotated
    /// away from <paramref name="rejectedToken"/>, reuses the fresh token without invoking
    /// the provider a second time. Evicts the rejected token before awaiting the provider.
    /// </summary>
    public async Task<string?> RefreshIfMatchesAsync(string? rejectedToken, CancellationToken ct)
    {
        if (_provider is null)
        {
            return _staticToken;
        }
        await _lock.WaitAsync(ct);
        try
        {
            if (_cached is { } current &&
                !string.Equals(current.Token, rejectedToken, StringComparison.Ordinal) &&
                (current.ExpiresAt is null || current.ExpiresAt > DateTimeOffset.UtcNow))
            {
                return current.Token;
            }
            _cached = null;
            return await FetchAndCacheLockedAsync(forceRefresh: true, ct);
        }
        finally
        {
            _lock.Release();
        }
    }

    private async Task<string> FetchAndCacheLockedAsync(bool forceRefresh, CancellationToken ct)
    {
        var fresh = await _provider!(forceRefresh, ct);
        ValidateToken(fresh.Token);
        _cached = fresh;
        return fresh.Token;
    }

    private bool IsExpiring(AccessToken token) =>
        token.ExpiresAt is { } exp && exp <= DateTimeOffset.UtcNow.Add(_refreshAhead);

    internal static void ValidateToken(string? token)
    {
        if (string.IsNullOrEmpty(token))
        {
            throw new StrataException("Unauthenticated", "bearer token must not be empty", "EMPTY_TOKEN");
        }
        foreach (var ch in token)
        {
            if (ch < 0x21 || ch > 0x7E)
            {
                throw new StrataException(
                    "Unauthenticated",
                    "bearer token contains invalid non-ASCII or whitespace characters",
                    "INVALID_TOKEN");
            }
        }
    }

    public void Dispose() => _lock.Dispose();
}
