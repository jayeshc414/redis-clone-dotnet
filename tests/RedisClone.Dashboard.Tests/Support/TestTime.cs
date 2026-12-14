using RedisClone.Dashboard.Services;

namespace RedisClone.Dashboard.Tests.Support;

/// <summary>A clock tests move by hand.</summary>
public sealed class ManualTime(DateTimeOffset start) : TimeProvider
{
    private DateTimeOffset _now = start;

    public override DateTimeOffset GetUtcNow() => _now;

    public void Advance(TimeSpan by) => _now += by;
}

/// <summary>A connector whose clients come from a factory.</summary>
public sealed class LambdaConnector(Func<string, IRedisClient> factory) : IRedisConnector
{
    private readonly Dictionary<string, IRedisClient> _shared = [];

    public Task<IRedisClient> GetSharedAsync(string endpoint, CancellationToken ct = default)
    {
        if (!_shared.TryGetValue(endpoint, out var c)) _shared[endpoint] = c = factory(endpoint);
        return Task.FromResult(c);
    }

    public Task<IRedisClient> OpenAsync(string endpoint, CancellationToken ct = default) => Task.FromResult(factory(endpoint));
}
