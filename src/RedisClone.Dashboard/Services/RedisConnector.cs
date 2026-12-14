using System.Collections.Concurrent;
using Microsoft.Extensions.Options;

namespace RedisClone.Dashboard.Services;

/// <summary>Settings bound from the "Dashboard" configuration section.</summary>
public sealed class DashboardOptions
{
    /// <summary>Servers offered in the picker; the first is selected at start.</summary>
    public List<string> Servers { get; set; } = [];

    /// <summary>Initial refresh interval in seconds (0 = paused).</summary>
    public int RefreshSeconds { get; set; } = 1;

    /// <summary>Optional password sent with AUTH on every connection.</summary>
    public string? Password { get; set; }
}

/// <summary>Hands out connections. Tests replace it with fakes.</summary>
public interface IRedisConnector
{
    /// <summary>A shared connection for polling and key operations (stateless commands only).</summary>
    Task<IRedisClient> GetSharedAsync(string endpoint, CancellationToken ct = default);

    /// <summary>A private connection the caller owns, for state such as SELECT or MULTI in the console.</summary>
    Task<IRedisClient> OpenAsync(string endpoint, CancellationToken ct = default);
}

/// <summary>
/// Keeps one shared connection per endpoint for the whole app: every browser tab polls through it,
/// so ten open dashboards cost the server one client, not ten.
/// </summary>
public sealed class RedisConnector(IOptions<DashboardOptions> options) : IRedisConnector, IAsyncDisposable
{
    private readonly ConcurrentDictionary<string, Lazy<Task<IRedisClient>>> _shared = new(StringComparer.OrdinalIgnoreCase);

    public async Task<IRedisClient> GetSharedAsync(string endpoint, CancellationToken ct = default)
    {
        while (true)
        {
            var lazy = _shared.GetOrAdd(endpoint, e => new Lazy<Task<IRedisClient>>(() => OpenAsync(e, CancellationToken.None)));
            IRedisClient client;
            try
            {
                client = await lazy.Value.WaitAsync(ct);
            }
            catch when (!ct.IsCancellationRequested)
            {
                _shared.TryRemove(new KeyValuePair<string, Lazy<Task<IRedisClient>>>(endpoint, lazy));
                throw;
            }

            if (client.IsConnected) return client;
            // The socket failed since it was cached: drop it and connect again.
            if (_shared.TryRemove(new KeyValuePair<string, Lazy<Task<IRedisClient>>>(endpoint, lazy))) await client.DisposeAsync();
        }
    }

    public async Task<IRedisClient> OpenAsync(string endpoint, CancellationToken ct = default) =>
        await RespClient.ConnectAsync(endpoint, options.Value.Password, ct: ct);

    public async ValueTask DisposeAsync()
    {
        foreach (var lazy in _shared.Values)
        {
            if (lazy.IsValueCreated && lazy.Value.IsCompletedSuccessfully) await lazy.Value.Result.DisposeAsync();
        }

        _shared.Clear();
    }
}
