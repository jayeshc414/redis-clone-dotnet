using System.Diagnostics;
using RedisClone.Protocol;
using RedisClone.Tests.Support;
using static RedisClone.Tests.Support.RespAssert;

namespace RedisClone.Tests.Integration;

/// <summary>Streams over TCP: IDs, ranges, trimming, blocking reads, consumer groups, XINFO, key commands.</summary>
public class StreamTests(ServerFixture fx) : IClassFixture<ServerFixture>
{
    protected ServerFixture Fx => fx;

    private static int _counter;

    private static string P() => "{x" + Interlocked.Increment(ref _counter) + "}";

    private RawClient Client() => new(fx.Port);

    private static string[] Ids(RespValue entries) => entries.Items!.Select(e => e.Items![0].AsString()!).ToArray();

    private async Task Parked(string name)
    {
        using var probe = Client();
        var sw = Stopwatch.StartNew();
        while (!Bulk(probe.Command("CLIENT", "LIST"))!.Split('\n').Any(l => l.Contains($" name={name} ", StringComparison.Ordinal) && l.Contains(" flags=b ", StringComparison.Ordinal)))
        {
            if (sw.ElapsedMilliseconds > 5000) throw new TimeoutException($"{name} never blocked");
            await Task.Delay(5, TestContext.Current.CancellationToken);
        }
    }

    private async Task<RawClient> Blocked(string name, params string[] cmd)
    {
        var c = Client();
        Ok(c.Command("CLIENT", "SETNAME", name));
        c.Send(CommandHarness.Encode(cmd));
        await Parked(name);
        return c;
    }

    [Fact]
    public void Auto_ids_increase_even_within_one_millisecond()
    {
        var p = P();
        using var c = Client();
        var ids = Enumerable.Range(0, 200).Select(i => Bulk(c.Command("XADD", p + "s", "*", "i", i.ToString()))!).ToList();
        var parsed = ids.Select(id => (ulong.Parse(id.Split('-')[0]), ulong.Parse(id.Split('-')[1]))).ToList();
        for (int i = 1; i < parsed.Count; i++) Assert.True(parsed[i].CompareTo(parsed[i - 1]) > 0, $"{ids[i - 1]} then {ids[i]}");
        Assert.Equal(ids, Ids(c.Command("XRANGE", p + "s", "-", "+")));
        Assert.Equal(ids.AsEnumerable().Reverse(), Ids(c.Command("XREVRANGE", p + "s", "+", "-")));
        Assert.Equal(200, Int(c.Command("XLEN", p + "s")));
    }

    [Fact]
    public void Ranges_cross_chunk_boundaries_both_ways()
    {
        var p = P();
        using var c = Client();
        for (int i = 1; i <= 350; i++) c.Command("XADD", p + "s", $"{i}-0", "v", i.ToString());
        Assert.Equal(Enumerable.Range(95, 11).Select(i => $"{i}-0"), Ids(c.Command("XRANGE", p + "s", "95", "105")));
        Assert.Equal(Enumerable.Range(95, 11).Reverse().Select(i => $"{i}-0"), Ids(c.Command("XREVRANGE", p + "s", "105", "95")));
        Assert.Equal(["100-0", "101-0"], Ids(c.Command("XRANGE", p + "s", "(99-0", "+", "COUNT", "2")));
        Assert.Equal(["300-0", "299-0"], Ids(c.Command("XREVRANGE", p + "s", "(301-0", "-", "COUNT", "2")));
        c.Command("XDEL", p + "s", "100-0", "101-0", "201-0");
        Assert.Equal(["99-0", "102-0"], Ids(c.Command("XRANGE", p + "s", "99", "102")));
        Assert.Equal(["202-0", "200-0"], Ids(c.Command("XREVRANGE", p + "s", "202", "200")));
    }

    [Fact]
    public void Approximate_trims_remove_whole_chunks_and_exact_trims_are_exact()
    {
        var p = P();
        using var c = Client();
        for (int i = 1; i <= 250; i++) c.Command("XADD", p + "s", $"{i}-0", "v", "x");
        Assert.Equal(100, Int(c.Command("XTRIM", p + "s", "MAXLEN", "~", "120"))); // one 100-entry chunk
        Assert.Equal(150, Int(c.Command("XLEN", p + "s")));
        Assert.Equal(0, Int(c.Command("XTRIM", p + "s", "MAXLEN", "~", "140", "LIMIT", "50"))); // a chunk is 100 > LIMIT
        Assert.Equal(30, Int(c.Command("XTRIM", p + "s", "MAXLEN", "120")));
        Assert.Equal(["131-0"], Ids(c.Command("XRANGE", p + "s", "-", "+", "COUNT", "1")));
        Assert.Equal(10, Int(c.Command("XTRIM", p + "s", "MINID", "141")));
        Assert.Equal(110, Int(c.Command("XLEN", p + "s")));
        var info = Array(c.Command("XINFO", "STREAM", p + "s"));
        Assert.Equal("250", info[System.Array.IndexOf(info, "entries-added") + 1]);
    }

    [Fact]
    public async Task Blocking_xread_waits_for_entries_after_dollar()
    {
        var p = P();
        using var c = Client();
        c.Command("XADD", p + "s", "1-1", "old", "1");
        using var w1 = await Blocked("xr1", "XREAD", "BLOCK", "0", "STREAMS", p + "s", "$");
        using var w2 = await Blocked("xr2", "XREAD", "COUNT", "5", "BLOCK", "5000", "STREAMS", p + "other", p + "s", "$", "$");
        c.Command("XADD", p + "s", "2-1", "new", "1");
        foreach (var w in new[] { w1, w2 })
        {
            var r = w.Read();
            Assert.Equal(p + "s", r.Items![0].Items![0].AsString());
            Assert.Equal(["2-1"], Ids(r.Items[0].Items![1])); // every XREAD waiter sees it: reads don't consume
        }
    }

    [Fact]
    public void Blocking_xread_times_out_and_never_waits_inside_multi()
    {
        var p = P();
        using var c = Client();
        var sw = Stopwatch.StartNew();
        Nil(c.Command("XREAD", "BLOCK", "100", "STREAMS", p + "s", "$"));
        Assert.InRange(sw.ElapsedMilliseconds, 80, 3000);
        Ok(c.Command("MULTI"));
        c.Command("XREAD", "BLOCK", "0", "STREAMS", p + "s", "$");
        var exec = c.Command("EXEC");
        Assert.True(exec.Items![0].IsNull);
    }

    [Fact]
    public async Task Blocked_group_readers_each_get_different_entries_in_arrival_order()
    {
        var p = P();
        using var c = Client();
        Ok(c.Command("XGROUP", "CREATE", p + "s", "g", "$", "MKSTREAM"));
        using var w1 = await Blocked("gr1", "XREADGROUP", "GROUP", "g", "alice", "COUNT", "1", "BLOCK", "0", "STREAMS", p + "s", ">");
        using var w2 = await Blocked("gr2", "XREADGROUP", "GROUP", "g", "bob", "COUNT", "1", "BLOCK", "0", "STREAMS", p + "s", ">");
        c.Command("XADD", p + "s", "1-1", "job", "1");
        Assert.Equal(["1-1"], Ids(w1.Read().Items![0].Items![1]));
        c.Command("XADD", p + "s", "2-1", "job", "2");
        Assert.Equal(["2-1"], Ids(w2.Read().Items![0].Items![1]));
        var summary = c.Command("XPENDING", p + "s", "g");
        Assert.Equal(2, summary.Items![0].Integer);
        Assert.Equal("[[alice, 1], [bob, 1]]", summary.Items[3].ToString());
    }

    [Fact]
    public async Task Destroying_the_group_wakes_its_readers_with_an_error()
    {
        var p = P();
        using var c = Client();
        Ok(c.Command("XGROUP", "CREATE", p + "s", "g", "$", "MKSTREAM"));
        using var w = await Blocked("gd", "XREADGROUP", "GROUP", "g", "c", "BLOCK", "0", "STREAMS", p + "s", ">");
        Assert.Equal(1, Int(c.Command("XGROUP", "DESTROY", p + "s", "g")));
        Assert.StartsWith("NOGROUP", Error(w.Read()));
    }

    [Fact]
    public async Task Commands_pipelined_behind_a_blocked_xread_run_after_it()
    {
        var p = P();
        using var w = Client();
        Ok(w.Command("CLIENT", "SETNAME", "piped-x"));
        w.Send(CommandHarness.Encode("XREAD", "BLOCK", "0", "STREAMS", p + "s", "$").Concat(CommandHarness.Encode("PING")).ToArray());
        await Parked("piped-x");
        using var c = Client();
        c.Command("XADD", p + "s", "5-5", "k", "v");
        Assert.Equal(RespPrefix.Array, w.Read().Type);
        Assert.Equal("PONG", Simple(w.Read()));
    }

    [Fact]
    public void Idle_entries_can_be_claimed_by_another_consumer()
    {
        var p = P();
        using var c = Client();
        for (int i = 1; i <= 5; i++) c.Command("XADD", p + "s", $"{i}-0", "n", i.ToString());
        Ok(c.Command("XGROUP", "CREATE", p + "s", "g", "0"));
        c.Command("XREADGROUP", "GROUP", "g", "crashed", "STREAMS", p + "s", ">");
        // Nothing is idle for an hour yet...
        Assert.Empty(c.Command("XCLAIM", p + "s", "g", "rescuer", "3600000", "1-0").Items!);
        Assert.Equal("0-0", c.Command("XAUTOCLAIM", p + "s", "g", "rescuer", "3600000", "0").Items![0].AsString());
        // ...but entries delivered long ago are (IDLE backdates the delivery time).
        c.Command("XCLAIM", p + "s", "g", "crashed", "0", "1-0", "2-0", "IDLE", "7200000", "JUSTID");
        var auto = c.Command("XAUTOCLAIM", p + "s", "g", "rescuer", "3600000", "0", "COUNT", "10", "JUSTID");
        Assert.Equal(["1-0", "2-0"], auto.Items![1].Items!.Select(i => i.AsString()!));
        var rows = c.Command("XPENDING", p + "s", "g", "-", "+", "10", "rescuer").Items!;
        Assert.Equal(2, rows.Length);
        Assert.Equal(1, rows[0].Items![3].Integer); // JUSTID claims do not count as deliveries
        Assert.Equal(2, Int(c.Command("XACK", p + "s", "g", "1-0", "2-0", "9-0")));
        Assert.Equal(3, c.Command("XPENDING", p + "s", "g").Items![0].Integer);
    }

    [Fact]
    public void Xinfo_reports_groups_consumers_and_lag()
    {
        var p = P();
        using var c = Client();
        for (int i = 1; i <= 4; i++) c.Command("XADD", p + "s", $"{i}-0", "n", i.ToString());
        Ok(c.Command("XGROUP", "CREATE", p + "s", "g", "0"));
        c.Command("XREADGROUP", "GROUP", "g", "c", "COUNT", "3", "STREAMS", p + "s", ">");
        var group = Array(c.Command("XINFO", "GROUPS", p + "s").Items![0]);
        Assert.Equal(["name", "g", "consumers", "1", "pending", "3", "last-delivered-id", "3-0", "entries-read", "3", "lag", "1"], group);
        var consumer = Array(c.Command("XINFO", "CONSUMERS", p + "s", "g").Items![0]);
        Assert.Equal(["name", "c", "pending", "3"], consumer[..4]);
        Assert.Equal("inactive", consumer[6]);
        var full = c.Command("XINFO", "STREAM", p + "s", "FULL");
        var keys = full.Items!.Where((_, i) => i % 2 == 0).Select(i => i.AsString()).ToList();
        Assert.Contains("entries", keys);
        Assert.Contains("groups", keys);
        c.Command("XDEL", p + "s", "4-0");
        // A deletion after the group's position makes its lag unknowable, as in Redis.
        Assert.True(Array(c.Command("XINFO", "GROUPS", p + "s").Items![0])[11] is null);
    }

    [Fact]
    public void A_group_behind_the_first_entry_re_estimates_its_counter_like_redis_8()
    {
        // Redis 8 (unlike 7.0) does not trust entries-read while the group is before the first entry:
        // entries there may have been deleted. Values taken from redis-server 8.0.5.
        var p = P();
        using var c = Client();
        c.Command("XADD", p + "s", "1-1", "a", "1");
        c.Command("XADD", p + "s", "1-2", "b", "2");
        c.Command("XADD", p + "s", "5-0", "c", "3");
        Ok(c.Command("XGROUP", "CREATE", p + "s", "g", "0"));
        c.Command("XDEL", p + "s", "1-1");
        Ok(c.Command("XGROUP", "SETID", p + "s", "g", "0", "ENTRIESREAD", "0"));
        Assert.Equal(["entries-read", "0", "lag", "2"], Array(c.Command("XINFO", "GROUPS", p + "s").Items![0])[8..]);
        c.Command("XREADGROUP", "GROUP", "g", "c", "NOACK", "STREAMS", p + "s", ">");
        Assert.Equal(["entries-read", "3", "lag", "0"], Array(c.Command("XINFO", "GROUPS", p + "s").Items![0])[8..]);
    }

    [Fact]
    public void Streams_work_with_generic_key_commands()
    {
        var p = P();
        using var c = Client();
        c.Command("XADD", p + "s", "1-1", "a", "1");
        Ok(c.Command("XGROUP", "CREATE", p + "s", "g", "0"));
        Assert.Equal("stream", Simple(c.Command("TYPE", p + "s")));
        Assert.Equal("stream", Bulk(c.Command("OBJECT", "ENCODING", p + "s")));
        Assert.StartsWith("WRONGTYPE", Error(c.Command("LPUSH", p + "s", "x")));
        Ok(c.Command("RENAME", p + "s", p + "moved"));
        Assert.Equal(1, Int(c.Command("XLEN", p + "moved")));
        Assert.Single(c.Command("XINFO", "GROUPS", p + "moved").Items!);
        Assert.Equal([p + "moved"], Array(c.Command("SCAN", "0", "MATCH", p + "*", "TYPE", "stream", "COUNT", "1000").Items![1]));
        Assert.Equal(1, Int(c.Command("DEL", p + "moved")));
    }

    [Fact]
    public void Resp3_xread_replies_with_a_map()
    {
        var p = P();
        using var c = Client();
        c.Command("HELLO", "3");
        c.Command("XADD", p + "s", "1-1", "a", "1");
        var r = c.Command("XREAD", "STREAMS", p + "s", "0");
        Assert.Equal(RespPrefix.Map, r.Type);
        Assert.Equal(RespPrefix.Null, c.Command("XREAD", "STREAMS", p + "none", "0").Type);
        Assert.Equal(RespPrefix.Map, c.Command("XINFO", "STREAM", p + "s").Type);
    }
}

public class ShardedStreamTests(ShardedServerFixture fx) : StreamTests(fx), IClassFixture<ShardedServerFixture>
{
    [Fact]
    public void Xread_over_keys_on_different_shards_is_rejected()
    {
        using var c = new RawClient(Fx.Port);
        var replies = Enumerable.Range(0, 16).Select(i => c.Command("XREAD", "STREAMS", "a", $"x{i}", "0", "0")).ToList();
        Assert.Contains(replies, r => r.Type == RespPrefix.Error && r.AsString()!.StartsWith("CROSSSLOT", StringComparison.Ordinal));
    }
}

public class RelaxedStreamTests(RelaxedShardedServerFixture fx) : StreamTests(fx), IClassFixture<RelaxedShardedServerFixture>;
