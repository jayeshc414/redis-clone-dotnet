using RedisClone.Tests.Support;
using StackExchange.Redis;

namespace RedisClone.Tests.Integration;

/// <summary>Compatibility with the most widely used .NET client, including its connection handshake.</summary>
public class StackExchangeRedisTests(ServerFixture fx) : IClassFixture<ServerFixture>, IAsyncLifetime
{
    private ConnectionMultiplexer _mux = null!;
    private IDatabase Db => _mux.GetDatabase();

    public async ValueTask InitializeAsync()
    {
        var options = ConfigurationOptions.Parse($"127.0.0.1:{fx.Port}");
        options.AbortOnConnectFail = true;
        options.ConnectTimeout = 5000;
        options.AllowAdmin = true;
        _mux = await ConnectionMultiplexer.ConnectAsync(options);
    }

    public async ValueTask DisposeAsync() => await _mux.DisposeAsync();

    [Fact]
    public async Task Strings_roundtrip()
    {
        Assert.True(await Db.StringSetAsync("se:k", "value"));
        Assert.Equal("value", (string?)await Db.StringGetAsync("se:k"));
        Assert.False(await Db.StringSetAsync("se:k", "other", when: When.NotExists));
        Assert.True((await Db.StringGetAsync("se:missing")).IsNull);
    }

    [Fact]
    public async Task Counters()
    {
        await Db.KeyDeleteAsync("se:c");
        Assert.Equal(5, await Db.StringIncrementAsync("se:c", 5));
        Assert.Equal(4, await Db.StringDecrementAsync("se:c"));
        Assert.Equal(5.5, await Db.StringIncrementAsync("se:c", 1.5));
    }

    [Fact]
    public async Task Expiry()
    {
        await Db.StringSetAsync("se:ttl", "v", TimeSpan.FromSeconds(30));
        var ttl = await Db.KeyTimeToLiveAsync("se:ttl");
        Assert.InRange(ttl!.Value.TotalSeconds, 28, 30);
        Assert.True(await Db.KeyPersistAsync("se:ttl"));
        Assert.Null(await Db.KeyTimeToLiveAsync("se:ttl"));
        await Db.StringSetAsync("se:short", "v", TimeSpan.FromMilliseconds(50));
        await Task.Delay(150, TestContext.Current.CancellationToken);
        Assert.False(await Db.KeyExistsAsync("se:short"));
    }

    [Fact]
    public async Task Multi_key()
    {
        await Db.StringSetAsync([new("se:a", "1"), new("se:b", "2")]);
        var values = await Db.StringGetAsync(["se:a", "se:b", "se:none"]);
        Assert.Equal(["1", "2", null], values.Select(v => (string?)v));
        Assert.Equal(2, await Db.KeyDeleteAsync(["se:a", "se:b"]));
    }

    [Fact]
    public async Task Heavy_concurrent_pipelining_through_one_multiplexer()
    {
        var tasks = Enumerable.Range(0, 10_000).Select(i => Db.StringSetAsync($"se:p:{i}", i)).ToArray();
        await Task.WhenAll(tasks);
        var gets = Enumerable.Range(0, 10_000).Select(i => Db.StringGetAsync($"se:p:{i}")).ToArray();
        await Task.WhenAll(gets);
        for (int i = 0; i < gets.Length; i++) Assert.Equal(i, (int)await gets[i]);
    }

    [Fact]
    public async Task Server_api()
    {
        var server = _mux.GetServer($"127.0.0.1:{fx.Port}");
        Assert.True((await server.PingAsync()) < TimeSpan.FromSeconds(1));
        var info = await server.InfoAsync("server");
        Assert.Contains(info.SelectMany(g => g), kv => kv.Key == "redis_version");
        await Db.StringSetAsync("se:scan:1", "x");
        Assert.Contains(server.Keys(pattern: "se:scan:*"), k => k == "se:scan:1");
    }

    [Fact]
    public async Task Resp3_connection()
    {
        var options = ConfigurationOptions.Parse($"127.0.0.1:{fx.Port}");
        options.Protocol = RedisProtocol.Resp3;
        await using var mux = await ConnectionMultiplexer.ConnectAsync(options);
        var db = mux.GetDatabase();
        await db.StringSetAsync("se:r3", "v");
        Assert.Equal("v", (string?)await db.StringGetAsync("se:r3"));
        Assert.Equal(RedisProtocol.Resp3, mux.GetServer($"127.0.0.1:{fx.Port}").Protocol);
    }
}
