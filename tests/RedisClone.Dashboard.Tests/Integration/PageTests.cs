using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using RedisClone.Dashboard.Components.Pages;
using RedisClone.Dashboard.Services;
using RedisClone.Server;
using ReplicationPage = RedisClone.Dashboard.Components.Pages.Replication;

namespace RedisClone.Dashboard.Tests.Integration;

/// <summary>Screens rendered with bUnit, talking to real servers over TCP.</summary>
public sealed class PageTests : BunitContext, IAsyncLifetime
{
    private readonly Servers _servers = new();
    private readonly RedisConnector _connector = Servers.Connector();
    private string _primary = "";
    private DashboardSession _session = null!;

    public async ValueTask InitializeAsync()
    {
        _primary = await _servers.StartAsync(c =>
        {
            c.Mode = ExecutionMode.Sharded;
            c.Shards = 2;
        });
        _session = new DashboardSession(_connector, Options.Create(new DashboardOptions { Servers = [_primary], RefreshSeconds = 0 }));
        Services.AddSingleton(_session);
        Services.AddSingleton<IRedisConnector>(_connector);
        JSInterop.Mode = JSRuntimeMode.Loose;
    }

    public new async ValueTask DisposeAsync()
    {
        await base.DisposeAsync();
        await _connector.DisposeAsync();
        await _servers.DisposeAsync();
    }

    private Task<IRedisClient> Client(string? endpoint = null) => _connector.GetSharedAsync(endpoint ?? _primary, Xunit.TestContext.Current.CancellationToken);

    [Fact]
    public async Task Session_polls_a_real_server()
    {
        var c = await Client();
        for (int i = 0; i < 10; i++) await c.ExecuteAsync("SET", $"k{i}", "v");
        await _session.RefreshAsync(Xunit.TestContext.Current.CancellationToken);

        Assert.True(_session.Connected, _session.Error);
        Assert.Equal(10, _session.Info.KeyCount);
        Assert.Equal("sharded ×2", _session.Info.ExecutionMode);
        Assert.Contains(_session.Info.CommandStats, s => s.Name == "set" && s.Calls == 10);
        Assert.Equal(DashboardSession.PingsPerPoll, _session.Latency.Samples);
        Assert.True(_session.Latency.P50 > 0);

        var overview = Render<Overview>();
        Assert.Equal("10", overview.Find("[data-testid=stat-keys] .stat-value").TextContent);
    }

    [Fact]
    public async Task Background_polling_runs_at_the_chosen_interval()
    {
        _session.SetRefresh(1);
        _session.Start();
        await Servers.Until(() => Task.FromResult(_session.Throughput.Count >= 2), "two polls");
        _session.SetRefresh(0);
        int count = _session.Throughput.Count;
        await Task.Delay(1500, Xunit.TestContext.Current.CancellationToken);
        Assert.Equal(count, _session.Throughput.Count);
        await _session.DisposeAsync();
    }

    [Fact]
    public async Task Keys_page_edits_a_hash_on_the_server()
    {
        var c = await Client();
        await c.ExecuteAsync("HSET", "user:1", "name", "Ada", "city", "London");
        await c.ExecuteAsync("SET", "user:2", "x");

        var cut = Render<Keys>();
        cut.WaitForAssertion(() => Assert.Equal(2, cut.FindAll("[data-testid=key-table] tbody tr").Count));
        cut.Find("[data-testid=pattern]").Change("user:*");
        cut.Find("form.search").Submit();
        cut.WaitForAssertion(() => Assert.Equal(2, cut.FindAll("[data-testid=key-table] tbody tr").Count));

        // SCAN order is unspecified: pick the hash's row by its text.
        cut.FindAll("[data-testid=key-table] tbody tr").First(r => r.TextContent.Contains("user:1", StringComparison.Ordinal)).Click();
        cut.WaitForAssertion(() => Assert.Equal(2, cut.FindAll("[data-testid=entries] tbody tr").Count));
        cut.FindAll("[data-testid=entries] .cell-input")[0].Input("Paris");
        cut.WaitForElement("[data-testid=entries] .btn-primary").Click();
        cut.WaitForAssertion(() => Assert.Empty(cut.FindAll("[data-testid=entries] .btn-primary")));
        Assert.Equal("Paris", (await c.ExecuteAsync("HGET", "user:1", "city")).AsString());

        cut.WaitForElement("[data-testid=delete]").Click();
        cut.WaitForElement("[data-testid=confirm]").Click();
        cut.WaitForAssertion(() => Assert.Single(cut.FindAll("[data-testid=key-table] tbody tr")));
        Assert.Equal(0, (await c.ExecuteAsync("EXISTS", "user:1")).Integer);
    }

    [Fact]
    public async Task Keys_page_shows_a_stream_with_its_groups_and_adds_entries()
    {
        var c = await Client();
        await c.ExecuteAsync("XADD", "events", "1-1", "type", "login", "user", "ada");
        await c.ExecuteAsync("XADD", "events", "2-1", "type", "logout");
        await c.ExecuteAsync("XGROUP", "CREATE", "events", "audit", "0");
        await c.ExecuteAsync("XREADGROUP", "GROUP", "audit", "worker", "COUNT", "1", "STREAMS", "events", ">");

        var cut = Render<Keys>();
        cut.WaitForAssertion(() => Assert.Single(cut.FindAll("[data-testid=key-table] tbody tr")));
        Assert.Contains("stream", cut.Find("[data-testid=key-table] tbody tr").TextContent, StringComparison.Ordinal);
        cut.Find("[data-testid=key-table] tbody tr").Click();
        cut.WaitForAssertion(() => Assert.Equal(2, cut.FindAll("[data-testid=stream-entries] tbody tr").Count));
        var rows = cut.FindAll("[data-testid=stream-entries] tbody tr");
        Assert.StartsWith("2-1", rows[0].TextContent.Trim(), StringComparison.Ordinal); // newest first
        Assert.Contains("type=login  user=ada", rows[1].TextContent, StringComparison.Ordinal);
        var group = cut.Find("[data-testid=stream-groups] tbody tr").TextContent;
        Assert.Contains("audit", group, StringComparison.Ordinal);
        Assert.Contains("1-1", group, StringComparison.Ordinal);

        cut.Find("[data-testid=add-name]").Change("type");
        cut.Find("[data-testid=add-value]").Change("signup");
        cut.Find("form.add-row").Submit();
        cut.WaitForAssertion(() => Assert.Equal(3, cut.FindAll("[data-testid=stream-entries] tbody tr").Count));
        Assert.Equal(3, (await c.ExecuteAsync("XLEN", "events")).Integer);

        cut.FindAll("[data-testid=stream-entries] tbody tr").Last().QuerySelector("button")!.Click();
        cut.WaitForAssertion(() => Assert.Equal(2, cut.FindAll("[data-testid=stream-entries] tbody tr").Count));
        Assert.Empty((await c.ExecuteAsync("XRANGE", "events", "1-1", "1-1")).Items!);
    }

    [Fact]
    public void Console_keeps_transaction_state_on_its_own_connection()
    {
        var cut = Render<RedisClone.Dashboard.Components.Pages.Console>();
        foreach (var line in new[] { "MULTI", "INCR counter", "INCR counter", "EXEC" })
        {
            cut.Find("[data-testid=command-input]").Input(line);
            cut.Find("form.terminal-input").Submit();
            cut.WaitForAssertion(() => Assert.False(cut.Find("[data-testid=command-input]").HasAttribute("disabled")));
        }

        cut.WaitForAssertion(() => Assert.Equal(4, cut.FindAll(".term-reply").Count));
        var replies = cut.FindAll(".term-reply").Select(r => r.TextContent).ToArray();
        Assert.Equal(["OK", "QUEUED", "QUEUED", "1) (integer) 1\n2) (integer) 2"], replies);
    }

    [Fact]
    public async Task Config_page_changes_settings_and_starts_a_snapshot()
    {
        await _session.RefreshAsync(Xunit.TestContext.Current.CancellationToken);
        var cut = Render<Config>();
        cut.WaitForAssertion(() => Assert.Equal("sharded ×2", cut.Find("[data-testid=execution-mode]").TextContent));

        cut.Find("[data-testid=appendfsync]").Change("always");
        cut.WaitForAssertion(() => Assert.Contains("appendfsync set", cut.Find("[data-testid=config-message]").TextContent));
        var c = await Client();
        Assert.Equal("always", (await c.ExecuteAsync("CONFIG", "GET", "appendfsync")).Items![1].AsString());

        cut.Find("[data-testid=save-rule]").Change("900 1 60 1000");
        cut.Find("[data-testid=apply-save]").Click();
        cut.WaitForAssertion(() => Assert.Equal("900 1 60 1000", cut.Find("[data-testid=save-rule]").GetAttribute("value")));

        cut.Find("[data-testid=bgsave]").Click();
        cut.WaitForAssertion(() => Assert.Contains("Background saving", cut.Find("[data-testid=config-message]").TextContent));
    }

    [Fact]
    public async Task Replication_page_adds_a_replica_and_promotes_it()
    {
        var replica = await _servers.StartAsync();
        var p = await Client();
        await p.ExecuteAsync("SET", "before", "1");
        await _session.RefreshAsync(Xunit.TestContext.Current.CancellationToken);

        var cut = Render<ReplicationPage>();
        Assert.Single(cut.FindAll("[data-testid=node]"));
        cut.Find("[data-testid=replica-address]").Change(replica);
        cut.Find("[data-testid=add-replica]").Click();
        cut.WaitForAssertion(() => Assert.Contains("now replicates", cut.Find("[data-testid=repl-message]").TextContent));

        var r = await Client(replica);
        await Servers.Until(async () => InfoSnapshot.Parse((await r.ExecuteAsync("INFO", "replication")).AsString()).MasterLinkUp, "link up");
        await Servers.Until(async () => (await r.ExecuteAsync("GET", "before")).AsString() == "1", "data synced");
        await Servers.Until(async () =>
        {
            await _session.RefreshAsync(Xunit.TestContext.Current.CancellationToken);
            return _session.Info.Replicas.Count == 1;
        }, "replica listed");

        cut.WaitForAssertion(() => Assert.Equal(2, cut.FindAll("[data-testid=node]").Count));
        Assert.Contains(replica, _session.Servers);

        // From the replica's point of view the page shows the primary's card too.
        await _session.SelectServerAsync(replica);
        cut.WaitForAssertion(() => Assert.Contains("this server", cut.FindAll("[data-testid=node]")[1].TextContent));
        cut.WaitForAssertion(() => Assert.Contains("online", cut.FindAll("[data-testid=node]")[0].TextContent));

        cut.Find("[data-testid=promote]").Click();
        cut.WaitForAssertion(() => Assert.Contains("is now a primary", cut.Find("[data-testid=repl-message]").TextContent));
        Assert.Equal("master", InfoSnapshot.Parse((await r.ExecuteAsync("INFO", "replication")).AsString()).Role);
        cut.WaitForAssertion(() => Assert.Single(cut.FindAll("[data-testid=node]")));
    }
}
