using System.Threading.Channels;
using RedisClone.Tests.Support;
using StackExchange.Redis;
using static RedisClone.Tests.Support.RespAssert;

namespace RedisClone.Tests.Integration;

public class PubSubTransactionIntegrationTests(ServerFixture fx) : IClassFixture<ServerFixture>, IAsyncLifetime
{
    private ConnectionMultiplexer _mux = null!;
    private IDatabase Db => _mux.GetDatabase();

    public async ValueTask InitializeAsync()
    {
        var options = ConfigurationOptions.Parse($"127.0.0.1:{fx.Port}");
        options.AbortOnConnectFail = true;
        _mux = await ConnectionMultiplexer.ConnectAsync(options);
    }

    public async ValueTask DisposeAsync() => await _mux.DisposeAsync();

    [Fact]
    public async Task StackExchange_subscriber_receives_published_messages()
    {
        var ct = TestContext.Current.CancellationToken;
        var received = Channel.CreateUnbounded<string>();
        var sub = _mux.GetSubscriber();
        await sub.SubscribeAsync(RedisChannel.Literal("se:chan"), (_, msg) => received.Writer.TryWrite(msg!));
        await sub.SubscribeAsync(RedisChannel.Pattern("se:pat:*"), (ch, msg) => received.Writer.TryWrite($"{ch}={msg}"));

        // Publish from a separate connection so it is a genuinely different client.
        await using var publisher = await ConnectionMultiplexer.ConnectAsync($"127.0.0.1:{fx.Port}");
        Assert.Equal(1, await publisher.GetDatabase().PublishAsync(RedisChannel.Literal("se:chan"), "one"));
        Assert.Equal(1, await publisher.GetDatabase().PublishAsync(RedisChannel.Literal("se:pat:x"), "two"));

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeout.CancelAfter(TimeSpan.FromSeconds(10));
        var got = new[] { await received.Reader.ReadAsync(timeout.Token), await received.Reader.ReadAsync(timeout.Token) };
        Assert.Contains("one", got);
        Assert.Contains("se:pat:x=two", got);
        await sub.UnsubscribeAllAsync();
    }

    [Fact]
    public async Task StackExchange_transaction_with_condition()
    {
        await Db.StringSetAsync("se:tx", "10");
        var tran = Db.CreateTransaction();
        tran.AddCondition(Condition.StringEqual("se:tx", "10"));
        var incr = tran.StringIncrementAsync("se:tx", 5);
        Assert.True(await tran.ExecuteAsync());
        Assert.Equal(15, await incr);

        tran = Db.CreateTransaction();
        tran.AddCondition(Condition.StringEqual("se:tx", "10")); // no longer true
        _ = tran.StringIncrementAsync("se:tx", 5);
        Assert.False(await tran.ExecuteAsync());
        Assert.Equal("15", (string?)await Db.StringGetAsync("se:tx"));
    }

    [Fact]
    public void Watch_conflict_across_real_connections()
    {
        using var a = new RawClient(fx.Port);
        using var b = new RawClient(fx.Port);
        Ok(a.Command("SET", "tcp:w", "1"));
        Ok(a.Command("WATCH", "tcp:w"));
        Ok(b.Command("SET", "tcp:w", "2"));
        Ok(a.Command("MULTI"));
        Assert.Equal("QUEUED", Simple(a.Command("SET", "tcp:w", "3")));
        Nil(a.Command("EXEC"));
        Assert.Equal("2", Bulk(a.Command("GET", "tcp:w")));
    }

    [Fact]
    public async Task Disconnected_subscriber_is_removed()
    {
        var sub = new RawClient(fx.Port);
        Assert.Equal(["subscribe", "tcp:gone", "1"], Array(sub.Command("SUBSCRIBE", "tcp:gone")));
        using var pub = new RawClient(fx.Port);
        Assert.Equal(1, Int(pub.Command("PUBLISH", "tcp:gone", "hi")));
        Assert.Equal(["message", "tcp:gone", "hi"], Array(sub.Read()));
        sub.Dispose();

        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (Int(pub.Command("PUBLISH", "tcp:gone", "x")) != 0)
        {
            Assert.True(DateTime.UtcNow < deadline, "subscriber was not cleaned up after disconnect");
            await Task.Delay(20, TestContext.Current.CancellationToken);
        }
    }

    [Fact]
    public void Many_messages_arrive_in_order()
    {
        using var sub = new RawClient(fx.Port);
        sub.Command("SUBSCRIBE", "tcp:order");
        using var pub = new RawClient(fx.Port);
        for (int i = 0; i < 2000; i++) pub.Send(CommandHarness.Encode("PUBLISH", "tcp:order", i.ToString()));
        for (int i = 0; i < 2000; i++) Assert.Equal(1, Int(pub.Read()));
        for (int i = 0; i < 2000; i++) Assert.Equal(i.ToString(), Array(sub.Read())[2]);
    }
}

/// <summary>A subscriber that never reads must be disconnected instead of growing memory without bound.</summary>
public class SlowSubscriberTests(SlowSubscriberTests.SmallLimitFixture fx) : IClassFixture<SlowSubscriberTests.SmallLimitFixture>
{
    public class SmallLimitFixture : ServerFixture
    {
        protected override RedisClone.Server.ServerConfig CreateConfig()
        {
            var c = base.CreateConfig();
            c.PubSubOutputLimit = 64 * 1024;
            return c;
        }
    }

    [Fact]
    public async Task Slow_subscriber_is_disconnected_at_output_limit()
    {
        using var sub = new RawClient(fx.Port);
        sub.Command("SUBSCRIBE", "slow");
        using var pub = new RawClient(fx.Port);
        var payload = new string('x', 16 * 1024);
        var deadline = DateTime.UtcNow.AddSeconds(20);
        // Keep publishing until the server drops the subscriber (receivers falls to 0).
        while (Int(pub.Command("PUBLISH", "slow", payload)) != 0)
        {
            Assert.True(DateTime.UtcNow < deadline, "slow subscriber was never disconnected");
        }

        await Task.Yield();
    }
}
