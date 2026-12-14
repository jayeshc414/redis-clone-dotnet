using RedisClone.Dashboard.Services;
using RedisClone.Protocol;

namespace RedisClone.Dashboard.Tests.Integration;

public sealed class RespClientTests : IAsyncLifetime
{
    private readonly Servers _servers = new();
    private string _endpoint = "";

    public async ValueTask InitializeAsync() => _endpoint = await _servers.StartAsync();

    public ValueTask DisposeAsync() => _servers.DisposeAsync();

    [Fact]
    public async Task Executes_and_pipelines_commands()
    {
        await using var c = await RespClient.ConnectAsync(_endpoint, ct: Xunit.TestContext.Current.CancellationToken);
        Assert.Equal("PONG", (await c.ExecuteAsync("PING")).AsString());
        Assert.Equal("OK", (await c.ExecuteAsync("SET", "ключ", "värde ✓")).AsString());
        Assert.Equal("värde ✓", (await c.ExecuteAsync("GET", "ключ")).AsString());

        var replies = await c.PipelineAsync([["INCR", "n"], ["INCR", "n"], ["GET", "missing"], ["LPUSH", "ключ", "x"]], Xunit.TestContext.Current.CancellationToken);
        Assert.Equal([1L, 2L], replies[..2].Select(r => r.Integer));
        Assert.True(replies[2].IsNull);
        Assert.Equal(RespPrefix.Error, replies[3].Type); // WRONGTYPE comes back as a value, not an exception
        Assert.StartsWith("WRONGTYPE", replies[3].AsString());
        await Assert.ThrowsAsync<RedisErrorException>(() => c.CheckedAsync("LPUSH", "ключ", "x"));
        Assert.True(c.IsConnected);
    }

    [Fact]
    public async Task A_closed_connection_is_reported_and_replaced()
    {
        await using var connector = Servers.Connector();
        var c1 = await connector.GetSharedAsync(_endpoint, Xunit.TestContext.Current.CancellationToken);
        Assert.Same(c1, await connector.GetSharedAsync(_endpoint, Xunit.TestContext.Current.CancellationToken));

        await c1.ExecuteAsync("QUIT");
        await Assert.ThrowsAnyAsync<IOException>(() => c1.ExecuteAsync("PING"));
        Assert.False(c1.IsConnected);

        var c2 = await connector.GetSharedAsync(_endpoint, Xunit.TestContext.Current.CancellationToken);
        Assert.NotSame(c1, c2);
        Assert.Equal("PONG", (await c2.ExecuteAsync("PING")).AsString());

        var own = await connector.OpenAsync(_endpoint, Xunit.TestContext.Current.CancellationToken);
        Assert.NotSame(c2, own);
        await own.DisposeAsync();
        await Assert.ThrowsAsync<ObjectDisposedException>(() => own.ExecuteAsync("PING"));
    }

    [Fact]
    public async Task Authenticates_and_fails_cleanly()
    {
        var secured = await _servers.StartAsync(c => c.RequirePass = "s3cret");
        await using (var c = await RespClient.ConnectAsync(secured, "s3cret", ct: Xunit.TestContext.Current.CancellationToken))
        {
            Assert.Equal("PONG", (await c.ExecuteAsync("PING")).AsString());
        }

        await Assert.ThrowsAsync<RedisErrorException>(() => RespClient.ConnectAsync(secured, "wrong", ct: Xunit.TestContext.Current.CancellationToken));
        await using var connector = Servers.Connector();
        await Assert.ThrowsAnyAsync<System.Net.Sockets.SocketException>(() => connector.GetSharedAsync("127.0.0.1:1", Xunit.TestContext.Current.CancellationToken));
    }
}

public sealed class KeyBrowserTests : IAsyncLifetime
{
    private readonly Servers _servers = new();
    private RespClient _c = null!;

    public async ValueTask InitializeAsync() =>
        _c = await RespClient.ConnectAsync(await _servers.StartAsync(c => c.Mode = ExecutionModeFor()), ct: Xunit.TestContext.Current.CancellationToken);

    /// <summary>Sharded mode spreads keys over shards, so SCAN's cursor crosses shard boundaries.</summary>
    private static RedisClone.Server.ExecutionMode ExecutionModeFor() => RedisClone.Server.ExecutionMode.Sharded;

    public async ValueTask DisposeAsync()
    {
        await _c.DisposeAsync();
        await _servers.DisposeAsync();
    }

    [Fact]
    public async Task Scans_with_a_pattern_in_pages_until_the_cursor_wraps()
    {
        for (int i = 0; i < 120; i++) await _c.ExecuteAsync("SET", $"user:{i}", "x");
        for (int i = 0; i < 30; i++) await _c.ExecuteAsync("SET", $"other:{i}", "x", "EX", "100");

        var all = new List<KeyRow>();
        string cursor = "0";
        int pages = 0;
        do
        {
            var page = await KeyBrowser.ScanAsync(_c, "user:*", cursor, pageSize: 25, Xunit.TestContext.Current.CancellationToken);
            all.AddRange(page.Keys);
            cursor = page.Cursor;
            pages++;
        }
        while (cursor != "0");

        Assert.True(pages > 1);
        Assert.Equal(120, all.Select(k => k.Key).Distinct().Count());
        Assert.All(all, k => Assert.Equal(("string", -1L), (k.Type, k.Ttl)));

        var other = await KeyBrowser.ScanAsync(_c, "other:*", ct: Xunit.TestContext.Current.CancellationToken);
        Assert.Equal(30, other.Keys.Count);
        Assert.All(other.Keys, k => Assert.InRange(k.Ttl, 1, 100));
        Assert.Empty((await KeyBrowser.ScanAsync(_c, "nothing:*", ct: Xunit.TestContext.Current.CancellationToken)).Keys);
    }

    [Fact]
    public async Task Loads_and_edits_every_type()
    {
        await KeyBrowser.CreateAsync(_c, "string", "s", "", "hello");
        await KeyBrowser.CreateAsync(_c, "list", "l", "", "a");
        await KeyBrowser.CreateAsync(_c, "hash", "h", "f1", "v1");
        await KeyBrowser.CreateAsync(_c, "set", "st", "m1", "");
        await KeyBrowser.CreateAsync(_c, "zset", "z", "alice", "10");

        var s = (await KeyBrowser.LoadAsync(_c, "s"))!;
        Assert.Equal(("string", "hello", 5L), (s.Type, s.StringValue, s.Length));
        await KeyBrowser.SetTtlAsync(_c, "s", 100);
        await KeyBrowser.SetStringAsync(_c, "s", "bye");
        s = (await KeyBrowser.LoadAsync(_c, "s"))!;
        Assert.Equal("bye", s.StringValue);
        Assert.InRange(s.Ttl, 1, 100); // SET ... KEEPTTL keeps the expiry
        await KeyBrowser.SetTtlAsync(_c, "s", 0);
        Assert.Equal(-1, (await KeyBrowser.LoadAsync(_c, "s"))!.Ttl);

        // Lists: remove by index keeps equal values elsewhere.
        foreach (var v in new[] { "b", "a", "c" }) await KeyBrowser.AddAsync(_c, "list", "l", "", v);
        await KeyBrowser.UpdateAsync(_c, "list", "l", "2", "A");
        await KeyBrowser.RemoveAsync(_c, "list", "l", "0");
        var l = (await KeyBrowser.LoadAsync(_c, "l"))!;
        Assert.Equal(["b", "A", "c"], l.Entries.Select(e => e.Value));
        Assert.Equal(["0", "1", "2"], l.Entries.Select(e => e.Name));

        await KeyBrowser.AddAsync(_c, "hash", "h", "f0", "v0");
        await KeyBrowser.UpdateAsync(_c, "hash", "h", "f1", "changed");
        var h = (await KeyBrowser.LoadAsync(_c, "h"))!;
        Assert.Equal([new Entry("f0", "v0"), new Entry("f1", "changed")], h.Entries);
        await KeyBrowser.RemoveAsync(_c, "hash", "h", "f0");
        Assert.Single((await KeyBrowser.LoadAsync(_c, "h"))!.Entries);

        await KeyBrowser.AddAsync(_c, "set", "st", "m0", "");
        Assert.Equal(["m0", "m1"], (await KeyBrowser.LoadAsync(_c, "st"))!.Entries.Select(e => e.Name));
        await KeyBrowser.RemoveAsync(_c, "set", "st", "m1");
        Assert.Equal(1, (await KeyBrowser.LoadAsync(_c, "st"))!.Length);

        await KeyBrowser.AddAsync(_c, "zset", "z", "bob", "5.5");
        await KeyBrowser.UpdateAsync(_c, "zset", "z", "alice", "1");
        var z = (await KeyBrowser.LoadAsync(_c, "z"))!;
        Assert.Equal([new Entry("alice", "1"), new Entry("bob", "5.5")], z.Entries);
        await Assert.ThrowsAsync<FormatException>(() => KeyBrowser.AddAsync(_c, "zset", "z", "x", "nan"));
        await KeyBrowser.RemoveAsync(_c, "zset", "z", "bob");
        Assert.Equal(1, (await KeyBrowser.LoadAsync(_c, "z"))!.Length);

        await Assert.ThrowsAsync<RedisErrorException>(() => KeyBrowser.UpdateAsync(_c, "list", "l", "99", "x"));
        await Assert.ThrowsAsync<InvalidOperationException>(() => KeyBrowser.AddAsync(_c, "string", "s", "", "x"));
        await Assert.ThrowsAsync<InvalidOperationException>(() => KeyBrowser.UpdateAsync(_c, "set", "st", "m0", "x"));
        await Assert.ThrowsAsync<InvalidOperationException>(() => KeyBrowser.RemoveAsync(_c, "string", "s", "x"));

        await KeyBrowser.DeleteAsync(_c, "h");
        Assert.Null(await KeyBrowser.LoadAsync(_c, "h"));
    }

    [Fact]
    public async Task Large_values_are_truncated_for_display()
    {
        var args = new List<string> { "RPUSH", "big" };
        args.AddRange(Enumerable.Range(0, KeyBrowser.MaxItems + 100).Select(i => i.ToString(System.Globalization.CultureInfo.InvariantCulture)));
        await _c.ExecuteAsync(args, Xunit.TestContext.Current.CancellationToken);
        var big = (await KeyBrowser.LoadAsync(_c, "big"))!;
        Assert.Equal(KeyBrowser.MaxItems, big.Entries.Count);
        Assert.Equal(KeyBrowser.MaxItems + 100, big.Length);
        Assert.True(big.Truncated);
    }
}
