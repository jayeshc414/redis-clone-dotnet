using AngleSharp.Dom;
using Microsoft.AspNetCore.Components;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.AspNetCore.Components.Web;
using RedisClone.Dashboard.Components.Layout;
using RedisClone.Dashboard.Components.Pages;
using RedisClone.Dashboard.Components.Shared;
using RedisClone.Dashboard.Services;
using RedisClone.Dashboard.Tests.Support;
using RedisClone.Protocol;
using ReplicationPage = RedisClone.Dashboard.Components.Pages.Replication;

namespace RedisClone.Dashboard.Tests.Components;

public abstract class DashboardTestBase : BunitContext
{
    protected const string Primary = "127.0.0.1:7001";
    protected const string ReplicaEndpoint = "127.0.0.1:7002";

    protected FakeConnector Connector { get; } = new();

    protected DashboardSession Session { get; }

    protected DashboardTestBase()
    {
        JSInterop.Mode = JSRuntimeMode.Loose;
        Session = this.AddDashboard(Connector, Primary, ReplicaEndpoint);
    }

    protected FakeRedisClient SharedClient(string endpoint = Primary) => Connector.Shared[endpoint];
}

public class OverviewTests : DashboardTestBase
{
    [Fact]
    public async Task Shows_info_stats_latency_and_top_commands()
    {
        Connector.Handlers[Primary] = SampleInfo.Server(SampleInfo.Primary);
        await Session.RefreshAsync(Xunit.TestContext.Current.CancellationToken);

        var cut = Render<Overview>();

        Assert.Equal("250", cut.Find("[data-testid=stat-ops] .stat-value").TextContent);
        Assert.Equal("12", cut.Find("[data-testid=stat-clients] .stat-value").TextContent);
        Assert.Equal("15.0 MB", cut.Find("[data-testid=stat-memory] .stat-value").TextContent);
        Assert.Equal("1,534", cut.Find("[data-testid=stat-keys] .stat-value").TextContent);
        Assert.Contains("90% hit rate", cut.Find("[data-testid=stat-keys]").TextContent);
        Assert.Contains("redis-clone-dotnet 7.2.4", cut.Markup);
        Assert.Contains("up 1h 2m", cut.Markup);

        var rows = cut.FindAll("[data-testid=top-commands] tbody tr");
        Assert.Equal(["get", "set", "hset"], rows.Select(r => r.QuerySelector("td")!.TextContent));
        Assert.Equal("width: 50%", rows[1].QuerySelector(".share span")!.GetAttribute("style"));

        Assert.Equal(3, cut.FindAll("[data-testid=latency-bars] .bar-row").Count);
        Assert.DoesNotContain("—", cut.Find("[data-testid=latency-bars]").TextContent);
        Assert.Equal(DashboardSession.PingsPerPoll, Session.Latency.Samples);
    }

    [Fact]
    public async Task Rerenders_after_each_poll_and_computes_rate_from_the_counter()
    {
        long total = 1000;
        var time = new ManualTime(DateTimeOffset.Parse("2026-01-01T00:00:00Z", System.Globalization.CultureInfo.InvariantCulture));
        Connector.Handlers[Primary] = SampleInfo.Server(SampleInfo.Primary, _ => null);
        var session = new DashboardSession(new LambdaConnector(_ => new FakeRedisClient(Primary, a => a[0] == "INFO"
            ? Resp.Bulk(SampleInfo.Primary.Replace("total_commands_processed:1000", $"total_commands_processed:{total}", StringComparison.Ordinal))
            : Resp.Simple("PONG"))), Microsoft.Extensions.Options.Options.Create(new DashboardOptions { Servers = [Primary], RefreshSeconds = 0 }), time);
        Services.AddSingleton(session);

        var cut = Render<Overview>();
        await session.RefreshAsync(Xunit.TestContext.Current.CancellationToken);
        time.Advance(TimeSpan.FromSeconds(2));
        total += 5000;
        await session.RefreshAsync(Xunit.TestContext.Current.CancellationToken);

        cut.WaitForAssertion(() => Assert.Equal("2,500", cut.Find("[data-testid=stat-ops] .stat-value").TextContent));
        Assert.Equal(2, session.Throughput.Count);

        // Samples older than the window fall off the chart.
        time.Advance(TimeSpan.FromSeconds(61));
        await session.RefreshAsync(Xunit.TestContext.Current.CancellationToken);
        Assert.Single(session.Throughput);
    }

    [Fact]
    public void Throughput_chart_draws_points_and_hover_columns()
    {
        var now = DateTimeOffset.UnixEpoch.AddDays(1);
        var points = new[] { new ThroughputPoint(now.AddSeconds(-30), 1000), new ThroughputPoint(now.AddSeconds(-15), 3000), new ThroughputPoint(now, 1500) };
        var cut = Render<ThroughputChart>(p => p.Add(c => c.Points, points).Add(c => c.Now, now));

        Assert.Equal(3, cut.FindAll(".tchart-col").Count);
        Assert.StartsWith("M500,", cut.Find("path.line").GetAttribute("d"));
        Assert.Equal(["4,000", "3,000", "2,000", "1,000", "0"], cut.FindAll(".tchart-y span").Select(s => s.TextContent));
        Assert.Equal("1.5k ops/s, now", cut.FindAll(".tchart-col")[2].GetAttribute("title")!.Replace("1,500", "1.5k", StringComparison.Ordinal));
        Assert.Contains("latest 1,500", cut.Find("[data-testid=throughput-chart]").GetAttribute("aria-label"));

        var empty = Render<ThroughputChart>(p => p.Add(c => c.Points, Array.Empty<ThroughputPoint>()));
        Assert.Contains("Waiting for samples", empty.Markup);
    }

    [Fact]
    public void Latency_bars_scale_to_the_maximum()
    {
        var cut = Render<LatencyBars>(p => p.Add(c => c.Summary, new LatencySummary(0.5, 2, 4, 30)));
        var fills = cut.FindAll(".bar-fill").Select(f => f.GetAttribute("style")).ToArray();
        Assert.Equal(["width: 12.5%", "width: 50%", "width: 100%"], fills);
        Assert.Equal(["500 µs", "2.00 ms", "4.00 ms"], cut.FindAll(".bar-value").Select(v => v.TextContent));
    }
}

public class LayoutTests : DashboardTestBase
{
    public LayoutTests() => SetRendererInfo(new RendererInfo("Server", isInteractive: true));

    private IRenderedComponent<MainLayout> RenderLayout() =>
        Render<MainLayout>(p => p.Add(l => l.Body, (RenderFragment)(b => b.AddMarkupContent(0, "<p id=body>page</p>"))));

    [Fact]
    public async Task Connection_box_shows_address_role_and_mode()
    {
        Connector.Handlers[Primary] = SampleInfo.Server(SampleInfo.Primary);
        var cut = RenderLayout();
        await Session.RefreshAsync(Xunit.TestContext.Current.CancellationToken);

        cut.WaitForAssertion(() => Assert.Contains("Connected", cut.Find("[data-testid=connection-box]").TextContent));
        var box = cut.Find("[data-testid=connection-box]").TextContent;
        Assert.Contains(Primary, box);
        Assert.Contains("primary", box);
        Assert.Contains("sharded ×4", box);
        Assert.Equal(5, cut.FindAll(".nav a").Count);
        Assert.NotNull(cut.Find("#body"));
    }

    [Fact]
    public async Task Unreachable_server_shows_an_error()
    {
        var cut = RenderLayout();
        await Session.RefreshAsync(Xunit.TestContext.Current.CancellationToken);
        cut.WaitForAssertion(() => Assert.Contains("Connection refused", cut.Find("[data-testid=connection-error]").TextContent));
        Assert.Contains("Unreachable", cut.Find("[data-testid=connection-box]").TextContent);
    }

    [Fact]
    public void Server_picker_switches_and_adds_servers()
    {
        Connector.Handlers[Primary] = SampleInfo.Server(SampleInfo.Primary);
        Connector.Handlers[ReplicaEndpoint] = SampleInfo.Server(SampleInfo.Replica);
        var cut = RenderLayout();

        cut.Find("[data-testid=server-select]").Change(ReplicaEndpoint);
        cut.WaitForAssertion(() => Assert.Contains("replica", cut.Find("[data-testid=connection-box]").TextContent));
        Assert.Equal(ReplicaEndpoint, Session.Endpoint);

        cut.Find("[data-testid=add-server]").Change("not a port:x");
        cut.Find("form.add-server").Submit();
        Assert.Contains("is not a valid host:port", cut.Markup);

        cut.Find("[data-testid=add-server]").Change("10.1.2.3:6380");
        cut.Find("form.add-server").Submit();
        Assert.Equal("10.1.2.3:6380", Session.Endpoint);
        Assert.Equal(3, cut.FindAll("[data-testid=server-select] option").Count);
    }

    [Fact]
    public void Refresh_control_changes_the_interval()
    {
        Connector.Handlers[Primary] = SampleInfo.Server(SampleInfo.Primary);
        var cut = RenderLayout();
        Assert.Equal(DashboardSession.RefreshChoices.Length, cut.FindAll("[data-testid=refresh-select] option").Count);
        cut.Find("[data-testid=refresh-select]").Change("5");
        Assert.Equal(5, Session.RefreshSeconds);
        cut.Find("[data-testid=refresh-select]").Change("0");
        Assert.Equal(0, Session.RefreshSeconds);
    }
}

public class KeysTests : DashboardTestBase
{
    private readonly Dictionary<string, (string Type, long Ttl)> _keys = new()
    {
        ["user:1"] = ("hash", -1),
        ["greeting"] = ("string", 120),
        ["queue"] = ("list", -1),
        ["tags"] = ("set", -1),
        ["board"] = ("zset", -1),
    };

    private RespValue Handle(string[] a) => a[0] switch
    {
        "SCAN" => Resp.Array(Resp.Bulk("0"), Resp.Bulks([.. _keys.Keys.Where(k => a[3] == "*" || k.StartsWith(a[3].TrimEnd('*'), StringComparison.Ordinal))])),
        "TYPE" => Resp.Simple(_keys.TryGetValue(a[1], out var k) ? k.Type : "none"),
        "TTL" => Resp.Int(_keys.TryGetValue(a[1], out var t) ? t.Ttl : -2),
        "HLEN" => Resp.Int(2),
        "HGETALL" => Resp.Bulks("name", "Ada", "city", "London"),
        "GET" => Resp.Bulk("hello"),
        "LLEN" => Resp.Int(2),
        "LRANGE" => Resp.Bulks("a", "b"),
        "SCARD" => Resp.Int(2),
        "SMEMBERS" => Resp.Bulks("y", "x"),
        "ZCARD" => Resp.Int(1),
        "ZRANGE" => Resp.Bulks("alice", "1820"),
        "DEL" => Remove(a[1]),
        "ZADD" when a[2] == "abc" => Resp.Error("ERR value is not a valid float"),
        _ => Resp.Ok,
    };

    private RespValue Remove(string key) => Resp.Int(_keys.Remove(key) ? 1 : 0);

    public KeysTests() => Connector.Handlers[Primary] = Handle;

    [Fact]
    public void Lists_keys_with_type_badges_and_ttl()
    {
        var cut = Render<Keys>();
        var rows = cut.FindAll("[data-testid=key-table] tbody tr");
        Assert.Equal(["board", "greeting", "queue", "tags", "user:1"], rows.Select(r => r.QuerySelector("td")!.TextContent));
        Assert.Equal("string", rows[1].QuerySelector(".badge")!.TextContent);
        Assert.Equal("2 m 0 s", rows[1].QuerySelector(".num")!.TextContent);
        Assert.True(SharedClient().Sent("SCAN 0 MATCH * COUNT 200"));

        cut.Find("[data-testid=pattern]").Change("us*");
        cut.Find("form.search").Submit();
        Assert.Single(cut.FindAll("[data-testid=key-table] tbody tr"));
        Assert.True(SharedClient().Sent("SCAN 0 MATCH us* COUNT 200"));
    }

    [Fact]
    public void Edits_a_hash_field_adds_one_and_removes_one()
    {
        var cut = Render<Keys>();
        Click(cut, "user:1");
        Assert.Equal("user:1", cut.Find("[data-testid=detail] h2").TextContent);
        Assert.Equal(["city", "name"], cut.FindAll("[data-testid=entries] tbody tr td:first-child").Select(c => c.TextContent));

        cut.FindAll("[data-testid=entries] .cell-input")[0].Input("Paris");
        cut.Find("[data-testid=entries] .btn-primary").Click();
        Assert.True(SharedClient().Sent("HSET user:1 city Paris"));

        cut.Find("[data-testid=add-name]").Change("plan");
        cut.Find("[data-testid=add-value]").Change("pro");
        cut.Find("form.add-row").Submit();
        Assert.True(SharedClient().Sent("HSET user:1 plan pro"));

        cut.FindAll("[data-testid=entries] .icon-btn")[1].Click();
        Assert.True(SharedClient().Sent("HDEL user:1 name"));
    }

    [Fact]
    public void Edits_a_string_and_its_ttl()
    {
        var cut = Render<Keys>();
        Click(cut, "greeting");
        Assert.Equal("hello", cut.Find("[data-testid=string-value]").GetAttribute("value"));
        Assert.Equal("2 m 0 s", cut.Find("[data-testid=ttl]").TextContent);

        cut.Find("[data-testid=string-value]").Change("bonjour");
        cut.Find("[data-testid=save-string]").Click();
        Assert.True(SharedClient().Sent("SET greeting bonjour KEEPTTL"));

        cut.Find("[data-testid=ttl-input]").Change("300");
        cut.Find("[data-testid=set-ttl]").Click();
        Assert.True(SharedClient().Sent("EXPIRE greeting 300"));

        cut.Find("[data-testid=persist]").Click();
        Assert.True(SharedClient().Sent("PERSIST greeting"));
    }

    [Theory]
    [InlineData("queue", "LSET queue 0 z", "RPUSH queue new")]
    [InlineData("board", "ZADD board 99 alice", "ZADD board 5 new")]
    public void Edits_list_items_and_zset_scores(string key, string update, string add)
    {
        var cut = Render<Keys>();
        Click(cut, key);
        cut.FindAll("[data-testid=entries] .cell-input")[0].Input(key == "queue" ? "z" : "99");
        cut.Find("[data-testid=entries] .btn-primary").Click();
        Assert.True(SharedClient().Sent(update));

        if (key == "board") cut.Find("[data-testid=add-name]").Change("new");
        cut.Find("[data-testid=add-value]").Change(key == "queue" ? "new" : "5");
        cut.Find("form.add-row").Submit();
        Assert.True(SharedClient().Sent(add));
    }

    [Fact]
    public void Server_errors_are_shown()
    {
        var cut = Render<Keys>();
        Click(cut, "board");
        cut.Find("[data-testid=add-name]").Change("m");
        cut.Find("[data-testid=add-value]").Change("abc");
        cut.Find("form.add-row").Submit();
        Assert.Contains("is not a valid score", cut.Find("[data-testid=keys-error]").TextContent);
    }

    [Fact]
    public void Set_members_are_listed_and_removed()
    {
        var cut = Render<Keys>();
        Click(cut, "tags");
        Assert.Equal(["x", "y"], cut.FindAll("[data-testid=entries] tbody tr td:first-child").Select(c => c.TextContent));
        Assert.Empty(cut.FindAll("[data-testid=entries] .cell-input"));
        cut.FindAll("[data-testid=entries] .icon-btn")[0].Click();
        Assert.True(SharedClient().Sent("SREM tags x"));
    }

    [Fact]
    public void Delete_asks_for_confirmation()
    {
        var cut = Render<Keys>();
        Click(cut, "greeting");
        cut.Find("[data-testid=delete]").Click();
        Assert.Contains("Delete key?", cut.Markup);

        cut.Find(".modal .btn:not(.btn-danger)").Click(); // cancel
        Assert.False(SharedClient().Sent("DEL greeting"));
        Assert.Empty(cut.FindAll(".modal"));

        cut.Find("[data-testid=delete]").Click();
        cut.Find("[data-testid=confirm]").Click();
        Assert.True(SharedClient().Sent("DEL greeting"));
        Assert.DoesNotContain("greeting", cut.FindAll("[data-testid=key-table] tbody td:first-child").Select(c => c.TextContent));
        Assert.Contains("Select a key", cut.Find("[data-testid=detail]").TextContent);
    }

    [Fact]
    public void Creates_a_key()
    {
        var cut = Render<Keys>();
        cut.Find("[data-testid=new-key]").Click();
        cut.Find("[data-testid=new-type]").Change("hash");
        cut.Find("[data-testid=new-key-name]").Change("user:2");
        cut.Find("[data-testid=new-key-field]").Change("name");
        cut.Find("[data-testid=new-key-value]").Change("Linus");
        _keys["user:2"] = ("hash", -1);
        cut.Find("[data-testid=create]").Click();
        Assert.True(SharedClient().Sent("HSET user:2 name Linus"));
        Assert.Equal("user:2", cut.Find("[data-testid=detail] h2").TextContent);
    }

    private static void Click(IRenderedComponent<Keys> cut, string key) =>
        cut.FindAll("[data-testid=key-table] tbody tr").First(r => r.QuerySelector("td")!.TextContent == key).Click();
}

public class ConsoleTests : DashboardTestBase
{
    public ConsoleTests() => Connector.Handlers[Primary] = a => a[0].ToUpperInvariant() switch
    {
        "SET" => Resp.Ok,
        "LRANGE" => Resp.Bulks("a", "b"),
        "BOOM" => Resp.Error("ERR unknown command 'BOOM'"),
        _ => Resp.Int(1),
    };

    private static void Run(IRenderedComponent<RedisClone.Dashboard.Components.Pages.Console> cut, string line)
    {
        cut.Find("[data-testid=command-input]").Input(line);
        cut.Find("form.terminal-input").Submit();
    }

    [Fact]
    public void Runs_commands_on_a_private_connection_and_formats_replies()
    {
        var cut = Render<RedisClone.Dashboard.Components.Pages.Console>();
        Run(cut, "SET greeting \"hello world\"");
        Run(cut, "LRANGE l 0 -1");
        Run(cut, "boom");

        var client = Assert.Single(Connector.Opened);
        Assert.Equal(["SET greeting hello world", "LRANGE l 0 -1", "boom"], client.Commands);
        Assert.False(Connector.Shared.ContainsKey(Primary)); // the shared polling connection is never used
        var replies = cut.FindAll(".term-reply");
        Assert.Equal("OK", replies[0].TextContent);
        Assert.Equal("1) \"a\"\n2) \"b\"", replies[1].TextContent);
        Assert.Contains("err", replies[2].ClassList);
    }

    [Fact]
    public void Rejects_streaming_commands_and_bad_quotes_locally()
    {
        var cut = Render<RedisClone.Dashboard.Components.Pages.Console>();
        Run(cut, "SUBSCRIBE news");
        Run(cut, "GET \"open");
        Assert.Empty(Connector.Opened);
        var replies = cut.FindAll(".term-reply");
        Assert.Contains("not supported", replies[0].TextContent);
        Assert.Contains("unbalanced", replies[1].TextContent);
    }

    [Fact]
    public void History_and_clear()
    {
        var cut = Render<RedisClone.Dashboard.Components.Pages.Console>();
        Run(cut, "INCR a");
        Run(cut, "INCR b");
        var input = cut.Find("[data-testid=command-input]");
        input.KeyDown(new KeyboardEventArgs { Key = "ArrowUp" });
        Assert.Equal("INCR b", cut.Find("[data-testid=command-input]").GetAttribute("value"));
        cut.Find("[data-testid=command-input]").KeyDown(new KeyboardEventArgs { Key = "ArrowUp" });
        Assert.Equal("INCR a", cut.Find("[data-testid=command-input]").GetAttribute("value"));
        cut.Find("[data-testid=command-input]").KeyDown(new KeyboardEventArgs { Key = "ArrowDown" });
        cut.Find("[data-testid=command-input]").KeyDown(new KeyboardEventArgs { Key = "ArrowDown" });
        Assert.Equal("", cut.Find("[data-testid=command-input]").GetAttribute("value"));

        Run(cut, "clear");
        Assert.Empty(cut.FindAll(".term-entry"));
        Assert.Equal(["INCR a", "INCR b", "clear"], cut.Instance.History);
    }

    [Fact]
    public async Task Failure_reports_an_error_and_reconnects_next_time()
    {
        var cut = Render<RedisClone.Dashboard.Components.Pages.Console>();
        Connector.Handlers.Remove(Primary);
        Run(cut, "GET k");
        Assert.Contains("Connection refused", cut.Find(".term-reply").TextContent);

        Connector.Handlers[Primary] = _ => Resp.Ok;
        Run(cut, "QUIT");
        Assert.True(Assert.Single(Connector.Opened).Disposed);
        await DisposeComponentsAsync();
    }
}

public class ReplicationPageTests : DashboardTestBase
{
    [Fact]
    public async Task Primary_view_shows_a_card_per_node_with_offset_and_lag()
    {
        Connector.Handlers[Primary] = SampleInfo.Server(SampleInfo.Primary);
        Connector.Handlers[ReplicaEndpoint] = _ => Resp.Ok;
        await Session.RefreshAsync(Xunit.TestContext.Current.CancellationToken);
        var cut = Render<ReplicationPage>();

        var nodes = cut.FindAll("[data-testid=node]");
        Assert.Equal(2, nodes.Count);
        Assert.Contains("Primary", nodes[0].TextContent);
        Assert.Equal("1,000", nodes[0].QuerySelector("[data-testid=offset]")!.TextContent);
        Assert.Equal("900", nodes[1].QuerySelector("[data-testid=offset]")!.TextContent);
        Assert.StartsWith("100 bytes", nodes[1].QuerySelector("[data-testid=lag]")!.TextContent);

        nodes[1].QuerySelector("[data-testid=promote]")!.Click();
        Assert.True(SharedClient(ReplicaEndpoint).Sent("REPLICAOF NO ONE"));
        Assert.Contains("is now a primary", cut.Find("[data-testid=repl-message]").TextContent);
    }

    [Fact]
    public async Task Add_replica_sends_replicaof_to_the_named_server()
    {
        Connector.Handlers[Primary] = SampleInfo.Server(SampleInfo.Primary);
        Connector.Handlers["10.0.0.9:6379"] = _ => Resp.Ok;
        await Session.RefreshAsync(Xunit.TestContext.Current.CancellationToken);
        var cut = Render<ReplicationPage>();

        cut.Find("[data-testid=replica-address]").Change("10.0.0.9");
        cut.Find("[data-testid=primary-address]").Change("10.0.0.1:7001");
        cut.Find("[data-testid=add-replica]").Click();
        Assert.True(SharedClient("10.0.0.9:6379").Sent("REPLICAOF 10.0.0.1 7001"));
        Assert.Contains("10.0.0.9:6379", Session.Servers);

        cut.Find("[data-testid=replica-address]").Change("bad:port");
        cut.Find("[data-testid=add-replica]").Click();
        Assert.Contains("not a valid", cut.Find("[data-testid=repl-message]").TextContent);

        cut.Find("[data-testid=replica-address]").Change("10.0.0.10:6379"); // nothing listens there
        cut.Find("[data-testid=add-replica]").Click();
        Assert.Contains("failed", cut.Find("[data-testid=repl-message]").TextContent);
    }

    [Fact]
    public async Task Replica_view_reads_the_primary_and_promotes_itself()
    {
        Connector.Handlers[Primary] = SampleInfo.Server(SampleInfo.Primary);
        Connector.Handlers[ReplicaEndpoint] = SampleInfo.Server(SampleInfo.Replica, _ => Resp.Ok);
        await Session.SelectServerAsync(ReplicaEndpoint);
        var cut = Render<ReplicationPage>();

        cut.WaitForAssertion(() => Assert.Equal("1,000", cut.FindAll("[data-testid=node]")[0].QuerySelector("[data-testid=offset]")!.TextContent));
        var nodes = cut.FindAll("[data-testid=node]");
        Assert.Equal(2, nodes.Count); // the primary lists this replica too; it is not shown twice
        Assert.Contains("this server", nodes[1].TextContent);
        Assert.StartsWith("200 bytes", nodes[1].QuerySelector("[data-testid=lag]")!.TextContent);
        Assert.Contains("link up", nodes[1].TextContent);

        nodes[1].QuerySelector("[data-testid=promote]")!.Click();
        Assert.True(SharedClient(ReplicaEndpoint).Sent("REPLICAOF NO ONE"));
    }
}

public class ConfigTests : DashboardTestBase
{
    private readonly Dictionary<string, string> _config = new()
    {
        ["appendonly"] = "no",
        ["appendfsync"] = "everysec",
        ["save"] = "3600 1",
        ["shards"] = "4",
    };

    public ConfigTests() => Connector.Handlers[Primary] = SampleInfo.Server(SampleInfo.Primary, a => a switch
    {
        ["CONFIG", "GET", _] => Resp.Bulks([.. _config.SelectMany(kv => new[] { kv.Key, kv.Value })]),
        ["CONFIG", "SET", "appendfsync", "bogus"] => Resp.Error("ERR Invalid argument"),
        ["CONFIG", "SET", var k, var v] => Set(k, v),
        ["BGSAVE"] => Resp.Simple("Background saving started"),
        ["BGREWRITEAOF"] => Resp.Simple("Background append only file rewriting started"),
        _ => null,
    });

    private RespValue Set(string k, string v)
    {
        _config[k] = v;
        return Resp.Ok;
    }

    [Fact]
    public async Task Shows_and_changes_persistence_settings()
    {
        await Session.RefreshAsync(Xunit.TestContext.Current.CancellationToken);
        var cut = Render<Config>();
        Assert.Equal("sharded ×4", cut.Find("[data-testid=execution-mode]").TextContent);
        Assert.Equal("everysec", cut.Find("[data-testid=appendfsync]").GetAttribute("value"));
        Assert.Equal("3600 1", cut.Find("[data-testid=save-rule]").GetAttribute("value"));
        Assert.Equal(4, cut.FindAll("[data-testid=config-table] tr").Count);

        cut.Find("[data-testid=appendonly]").Change(true);
        Assert.True(SharedClient().Sent("CONFIG SET appendonly yes"));
        cut.Find("[data-testid=appendfsync]").Change("always");
        Assert.True(SharedClient().Sent("CONFIG SET appendfsync always"));
        Assert.Contains("appendfsync set to \"always\"", cut.Find("[data-testid=config-message]").TextContent);

        cut.Find("[data-testid=save-rule]").Change("900 1");
        cut.Find("[data-testid=apply-save]").Click();
        Assert.True(SharedClient().Sent("CONFIG SET save 900 1"));
        Assert.Equal("900 1", cut.Find("[data-testid=save-rule]").GetAttribute("value"));

        cut.Find("[data-testid=appendfsync]").Change("bogus");
        Assert.Contains("Invalid argument", cut.Find("[data-testid=config-message]").TextContent);
    }

    [Fact]
    public void Background_save_and_rewrite()
    {
        var cut = Render<Config>();
        cut.Find("[data-testid=bgsave]").Click();
        Assert.Equal("Background saving started", cut.Find("[data-testid=config-message]").TextContent);
        cut.Find("[data-testid=bgrewriteaof]").Click();
        Assert.True(SharedClient().Sent("BGREWRITEAOF"));
    }
}
