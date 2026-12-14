using System.Diagnostics;
using RedisClone.Protocol;
using RedisClone.Tests.Support;
using static RedisClone.Tests.Support.RespAssert;

namespace RedisClone.Tests.Integration;

/// <summary>
/// Blocking list and sorted-set commands over real TCP connections: serving order, timeouts,
/// transactions, disconnects and pipelining. Rerun on the sharded executors below.
/// Every test uses its own key prefix (with a hash tag, so related keys share a shard).
/// </summary>
public class BlockingTests(ServerFixture fx) : IClassFixture<ServerFixture>
{
    protected ServerFixture Fx => fx;

    private static int _counter;

    /// <summary>A fresh hash-tagged key prefix, unique per test.</summary>
    protected static string P() => "{b" + Interlocked.Increment(ref _counter) + "}";

    private RawClient Client() => new(fx.Port);

    private long BlockedClients()
    {
        using var c = Client();
        var info = Bulk(c.Command("INFO", "clients"))!;
        var line = info.Split("\r\n").First(l => l.StartsWith("blocked_clients:", StringComparison.Ordinal));
        return long.Parse(line["blocked_clients:".Length..]);
    }

    protected async Task BlockedAtMost(long n)
    {
        var sw = Stopwatch.StartNew();
        while (BlockedClients() > n)
        {
            if (sw.ElapsedMilliseconds > 5000) throw new TimeoutException($"expected at most {n} blocked clients, have {BlockedClients()}");
            await Task.Delay(10, TestContext.Current.CancellationToken);
        }
    }

    private static int _names;

    /// <summary>Sends a command without reading the reply, then waits until the server has parked it.</summary>
    protected async Task<RawClient> Blocked(params string[] cmd)
    {
        var c = Client();
        await Park(c, cmd);
        return c;
    }

    /// <summary>Sends a blocking command on an existing connection and waits until CLIENT LIST shows it blocked.</summary>
    protected async Task Park(RawClient c, params string[] cmd)
    {
        string name = "w" + Interlocked.Increment(ref _names);
        Ok(c.Command("CLIENT", "SETNAME", name));
        c.Send(CommandHarness.Encode(cmd));
        await WaitFlag(name, "b");
    }

    private async Task WaitFlag(string name, string flag)
    {
        using var probe = Client();
        var sw = Stopwatch.StartNew();
        while (true)
        {
            var line = Bulk(probe.Command("CLIENT", "LIST"))!.Split('\n').FirstOrDefault(l => l.Contains($" name={name} ", StringComparison.Ordinal));
            if (line is not null && line.Contains($" flags={flag} ", StringComparison.Ordinal)) return;
            if (sw.ElapsedMilliseconds > 5000) throw new TimeoutException($"client {name} never showed flags={flag}: {line}");
            await Task.Delay(5, TestContext.Current.CancellationToken);
        }
    }

    [Fact]
    public async Task Waiters_on_one_key_are_served_in_arrival_order()
    {
        var p = P();
        using var c1 = await Blocked("BLPOP", p + "q", "0");
        using var c2 = await Blocked("BLPOP", p + "q", "0");
        using var c3 = await Blocked("BRPOP", p + "q", "0");
        using var c = Client();
        Assert.Equal(2, Int(c.Command("RPUSH", p + "q", "a", "b")));
        Assert.Equal([p + "q", "a"], Array(c1.Read()));
        Assert.Equal([p + "q", "b"], Array(c2.Read()));
        Assert.Equal(1, Int(c.Command("LPUSH", p + "q", "c")));
        Assert.Equal([p + "q", "c"], Array(c3.Read()));
        Assert.Equal(0, Int(c.Command("EXISTS", p + "q")));
    }

    [Fact]
    public async Task One_push_of_many_values_serves_every_waiter_and_keeps_the_rest()
    {
        var p = P();
        using var c1 = await Blocked("BLPOP", p + "q", "0");
        using var c2 = await Blocked("BLPOP", p + "q", "0");
        using var c = Client();
        Assert.Equal(4, Int(c.Command("RPUSH", p + "q", "1", "2", "3", "4")));
        Assert.Equal("1", Array(c1.Read())[1]);
        Assert.Equal("2", Array(c2.Read())[1]);
        Assert.Equal(["3", "4"], Array(c.Command("LRANGE", p + "q", "0", "-1")));
    }

    [Fact]
    public async Task Waiting_on_several_keys_returns_the_first_that_gets_data()
    {
        var p = P();
        using var w = await Blocked("BLPOP", p + "a", p + "b", "0");
        using var c = Client();
        c.Command("RPUSH", p + "b", "x");
        Assert.Equal([p + "b", "x"], Array(w.Read()));

        // With data already present, the leftmost non-empty key wins without blocking.
        c.Command("RPUSH", p + "b", "y");
        c.Command("RPUSH", p + "a", "z");
        Assert.Equal([p + "a", "z"], Array(c.Command("BLPOP", p + "a", p + "b", "0")));
    }

    [Fact]
    public void Timeouts_reply_nil_after_roughly_the_requested_time()
    {
        var p = P();
        using var c = Client();
        var sw = Stopwatch.StartNew();
        Nil(c.Command("BLPOP", p + "none", "0.2"));
        Assert.InRange(sw.ElapsedMilliseconds, 150, 3000);
        Nil(c.Command("BRPOP", p + "none", "0.01"));
        Nil(c.Command("BLMOVE", p + "none", p + "d", "LEFT", "RIGHT", "0.01"));
        Nil(c.Command("BRPOPLPUSH", p + "none", p + "d", "0.01"));
        Nil(c.Command("BLMPOP", "0.01", "1", p + "none", "LEFT"));
        Nil(c.Command("BZPOPMIN", p + "none", "0.01"));
        Nil(c.Command("BZPOPMAX", p + "none", "0.01"));
        Nil(c.Command("BZMPOP", "0.01", "1", p + "none", "MAX"));
        Assert.Equal("PONG", Simple(c.Command("PING"))); // the connection is usable afterwards
    }

    [Fact]
    public void Bad_timeouts_are_rejected()
    {
        using var c = Client();
        Assert.Equal("ERR timeout is negative", Error(c.Command("BLPOP", "k", "-1")));
        Assert.Equal("ERR timeout is not a float or out of range", Error(c.Command("BLPOP", "k", "soon")));
        Assert.Equal("ERR timeout is out of range", Error(c.Command("BZPOPMIN", "k", "inf")));
    }

    [Fact]
    public async Task Inside_multi_blocking_commands_return_nil_at_once()
    {
        var p = P();
        using var c = Client();
        Ok(c.Command("MULTI"));
        Assert.Equal("QUEUED", Simple(c.Command("BLPOP", p + "q", "0")));
        Assert.Equal("QUEUED", Simple(c.Command("BZPOPMIN", p + "z", "0")));
        Assert.Equal("QUEUED", Simple(c.Command("BLMOVE", p + "q", p + "d", "LEFT", "LEFT", "0")));
        Assert.Equal("QUEUED", Simple(c.Command("RPUSH", p + "q", "v")));
        Assert.Equal("QUEUED", Simple(c.Command("BLPOP", p + "q", "0")));
        var replies = c.Command("EXEC");
        Assert.Equal(RespPrefix.Array, replies.Type);
        Assert.True(replies.Items![0].IsNull);
        Assert.True(replies.Items[1].IsNull);
        Assert.True(replies.Items[2].IsNull);
        Assert.Equal(1, replies.Items[3].Integer);
        Assert.Equal([p + "q", "v"], Array(replies.Items[4]));
        await Task.CompletedTask;
    }

    [Fact]
    public async Task A_push_inside_exec_serves_waiters_after_the_transaction()
    {
        var p = P();
        using var w = await Blocked("BLPOP", p + "q", "0");
        using var c = Client();
        Ok(c.Command("MULTI"));
        c.Command("RPUSH", p + "q", "a");
        c.Command("LPOP", p + "q"); // the waiter must not see the intermediate state
        c.Command("RPUSH", p + "q", "b");
        var exec = c.Command("EXEC");
        Assert.Equal(3, exec.Items!.Length);
        Assert.Equal([p + "q", "b"], Array(w.Read()));
    }

    [Fact]
    public async Task A_disconnected_waiter_is_forgotten_and_pops_nothing()
    {
        var p = P();
        var gone = await Blocked("BLPOP", p + "q", "0");
        gone.Dispose();
        await Task.Delay(100, TestContext.Current.CancellationToken);
        using var c = Client();
        c.Command("RPUSH", p + "q", "kept");
        Assert.Equal(["kept"], Array(c.Command("LRANGE", p + "q", "0", "-1")));
    }

    [Fact]
    public async Task A_disconnected_waiter_does_not_take_a_turn_from_the_next_one()
    {
        var p = P();
        var gone = await Blocked("BLPOP", p + "q", "0");
        using var w = await Blocked("BLPOP", p + "q", "0");
        gone.Dispose();
        await Task.Delay(50, TestContext.Current.CancellationToken);
        using var c = Client();
        c.Command("RPUSH", p + "q", "v");
        Assert.Equal([p + "q", "v"], Array(w.Read()));
    }

    [Fact]
    public async Task Client_kill_ends_a_blocked_connection()
    {
        var p = P();
        using var w = await Blocked("BLPOP", p + "q", "0");
        using var c = Client();
        // The newest connection other than ours is the blocked one.
        var ids = Bulk(c.Command("CLIENT", "LIST"))!.Split('\n', StringSplitOptions.RemoveEmptyEntries)
            .Where(l => l.Contains("cmd=blpop", StringComparison.Ordinal))
            .Select(l => l.Split(' ')[0]["id=".Length..]).ToList();
        Assert.NotEmpty(ids);
        foreach (var id in ids) c.Command("CLIENT", "KILL", "ID", id);
        Assert.True(w.IsClosedByServer());
        c.Command("RPUSH", p + "q", "v");
        Assert.Equal(1, Int(c.Command("LLEN", p + "q")));
    }

    [Fact]
    public async Task Commands_pipelined_behind_a_blocking_one_wait_their_turn()
    {
        var p = P();
        using var w = Client();
        Ok(w.Command("CLIENT", "SETNAME", "piped"));
        w.Send(CommandHarness.Encode("BLPOP", p + "q", "0").Concat(CommandHarness.Encode("SET", p + "after", "1"))
            .Concat(CommandHarness.Encode("PING")).ToArray());
        await WaitFlag("piped", "b");
        using var c = Client();
        Nil(c.Command("GET", p + "after")); // SET has not run yet
        c.Command("RPUSH", p + "q", "v");
        Assert.Equal([p + "q", "v"], Array(w.Read()));
        Ok(w.Read());
        Assert.Equal("PONG", Simple(w.Read()));
    }

    [Fact]
    public async Task A_waiter_keeps_waiting_while_the_key_holds_another_type()
    {
        var p = P();
        using var w = await Blocked("BLPOP", p + "q", "0");
        using var c = Client();
        Ok(c.Command("SET", p + "q", "string"));
        await Task.Delay(50, TestContext.Current.CancellationToken);
        c.Command("DEL", p + "q");
        c.Command("RPUSH", p + "q", "v");
        Assert.Equal([p + "q", "v"], Array(w.Read()));

        // A key that already holds another type is an error up front.
        c.Command("SET", p + "str", "x");
        Assert.StartsWith("WRONGTYPE", Error(c.Command("BLPOP", p + "str", "0")));
        Assert.StartsWith("WRONGTYPE", Error(c.Command("BLMOVE", p + "str", p + "d", "LEFT", "LEFT", "0")));
    }

    [Fact]
    public async Task Blmove_waits_on_the_source_and_pushes_to_the_destination()
    {
        var p = P();
        using var w = await Blocked("BLMOVE", p + "src", p + "dst", "RIGHT", "LEFT", "0");
        using var c = Client();
        c.Command("RPUSH", p + "src", "a", "b");
        Assert.Equal("b", Bulk(w.Read()));
        Assert.Equal(["a"], Array(c.Command("LRANGE", p + "src", "0", "-1")));
        Assert.Equal(["b"], Array(c.Command("LRANGE", p + "dst", "0", "-1")));

        using var w2 = await Blocked("BRPOPLPUSH", p + "src2", p + "dst", "0");
        c.Command("LPUSH", p + "src2", "z");
        Assert.Equal("z", Bulk(w2.Read()));
        Assert.Equal(["z", "b"], Array(c.Command("LRANGE", p + "dst", "0", "-1")));
    }

    [Fact]
    public async Task A_served_blmove_can_wake_a_waiter_on_its_destination()
    {
        var p = P();
        using var mover = await Blocked("BLMOVE", p + "a", p + "b", "LEFT", "RIGHT", "0");
        using var popper = await Blocked("BLPOP", p + "b", "0");
        using var c = Client();
        c.Command("RPUSH", p + "a", "x");
        Assert.Equal("x", Bulk(mover.Read()));
        Assert.Equal([p + "b", "x"], Array(popper.Read()));
        Assert.Equal(0, Int(c.Command("EXISTS", p + "a", p + "b")));
    }

    [Fact]
    public async Task Blmove_to_a_wrong_type_destination_errors_once_data_arrives()
    {
        var p = P();
        using var c = Client();
        c.Command("SET", p + "dst", "string");
        using var w = await Blocked("BLMOVE", p + "src", p + "dst", "LEFT", "LEFT", "0");
        c.Command("RPUSH", p + "src", "v");
        Assert.StartsWith("WRONGTYPE", Error(w.Read()));
        Assert.Equal(["v"], Array(c.Command("LRANGE", p + "src", "0", "-1")));
    }

    [Fact]
    public async Task Blmpop_and_bzmpop_return_up_to_count_elements()
    {
        var p = P();
        using var w = await Blocked("BLMPOP", "0", "2", p + "l1", p + "l2", "RIGHT", "COUNT", "2");
        using var c = Client();
        c.Command("RPUSH", p + "l2", "a", "b", "c");
        var r = w.Read();
        Assert.Equal(p + "l2", r.Items![0].AsString());
        Assert.Equal(["c", "b"], Array(r.Items[1]));

        using var z = await Blocked("BZMPOP", "0", "1", p + "z", "MIN", "COUNT", "5");
        c.Command("ZADD", p + "z", "2", "two", "1", "one");
        var zr = z.Read();
        Assert.Equal(p + "z", zr.Items![0].AsString());
        Assert.Equal(["one", "1"], Array(zr.Items[1].Items![0]));
        Assert.Equal(["two", "2"], Array(zr.Items[1].Items![1]));
        Assert.Equal(0, Int(c.Command("EXISTS", p + "z")));
    }

    [Fact]
    public async Task Bzpopmin_and_bzpopmax_serve_the_extreme_member()
    {
        var p = P();
        using var lo = await Blocked("BZPOPMIN", p + "z", "0");
        using var hi = await Blocked("BZPOPMAX", p + "z", "0");
        using var c = Client();
        c.Command("ZADD", p + "z", "1", "a", "2", "b", "3", "c");
        Assert.Equal([p + "z", "a", "1"], Array(lo.Read()));
        Assert.Equal([p + "z", "c", "3"], Array(hi.Read()));
        Assert.Equal(["b"], Array(c.Command("ZRANGE", p + "z", "0", "-1")));
    }

    [Fact]
    public async Task Waiters_in_another_database_are_not_served_by_this_one()
    {
        var p = P();
        using var w = Client();
        Ok(w.Command("SELECT", "3"));
        await Park(w, "BLPOP", p + "q", "0");
        using var c = Client();
        c.Command("RPUSH", p + "q", "db0");
        Assert.Equal(1, Int(c.Command("LLEN", p + "q")));
        Ok(c.Command("SELECT", "3"));
        c.Command("RPUSH", p + "q", "db3");
        Assert.Equal([p + "q", "db3"], Array(w.Read()));
    }

    [Fact]
    public async Task Resp3_clients_get_a_null_on_timeout()
    {
        var p = P();
        using var c = Client();
        c.Command("HELLO", "3");
        var r = c.Command("BLPOP", p + "q", "0.01");
        Assert.Equal(RespPrefix.Null, r.Type);
        using var w = Client();
        w.Command("HELLO", "3");
        await Park(w, "BZPOPMIN", p + "z", "0");
        c.Command("ZADD", p + "z", "1.5", "m");
        var served = w.Read();
        Assert.Equal(RespPrefix.Array, served.Type);
        Assert.Equal(RespPrefix.Double, served.Items![2].Type);
    }

    [Fact]
    public async Task Blocked_clients_counter_tracks_waiters()
    {
        var p = P();
        await BlockedAtMost(0); // waiters from earlier tests have gone
        using (await Blocked("BLPOP", p + "q", "0"))
        {
            Assert.Equal(1, BlockedClients());
        }

        await BlockedAtMost(0);
        using var t = Client();
        Nil(t.Command("BLPOP", p + "q", "0.05"));
        Assert.Equal(0, BlockedClients());
    }

    [Fact]
    public async Task Many_producers_and_consumers_lose_and_duplicate_nothing()
    {
        var p = P();
        const int consumers = 8, perConsumer = 50;
        var got = new System.Collections.Concurrent.ConcurrentBag<string>();
        var tasks = Enumerable.Range(0, consumers).Select(_ => Task.Run(() =>
        {
            using var c = Client();
            for (int i = 0; i < perConsumer; i++) got.Add(Array(c.Command("BLPOP", p + "q", "10"))[1]!);
        })).ToList();
        using (var prod = Client())
        {
            for (int i = 0; i < consumers * perConsumer; i++) prod.Command("RPUSH", p + "q", i.ToString());
        }

        await Task.WhenAll(tasks);
        Assert.Equal(consumers * perConsumer, got.Count);
        Assert.Equal(consumers * perConsumer, got.Distinct().Count());
    }

    [Fact]
    public void Lmpop_and_zmpop_validate_their_arguments()
    {
        using var c = Client();
        Assert.Equal("ERR numkeys should be greater than 0", Error(c.Command("LMPOP", "0", "k", "LEFT")));
        Assert.Equal("ERR syntax error", Error(c.Command("LMPOP", "1", "k", "UP")));
        Assert.Equal("ERR count should be greater than 0", Error(c.Command("LMPOP", "1", "k", "LEFT", "COUNT", "0")));
        Assert.Equal("ERR syntax error", Error(c.Command("ZMPOP", "3", "k", "MIN")));
        Assert.StartsWith("ERR wrong number of arguments", Error(c.Command("BLMPOP", "0", "1", "k")));
    }
}

public class ShardedBlockingTests(ShardedServerFixture fx) : BlockingTests(fx), IClassFixture<ShardedServerFixture>
{
    [Fact]
    public void Keys_on_different_shards_are_rejected()
    {
        using var c = new RawClient(Fx.Port);
        // Find two keys that hash to different shards (16 candidates make a clash vanishingly unlikely).
        var replies = Enumerable.Range(0, 16).Select(i => c.Command("BLPOP", "a", $"x{i}", "0.01")).ToList();
        Assert.Contains(replies, r => r.Type == RespPrefix.Error && r.AsString()!.StartsWith("CROSSSLOT", StringComparison.Ordinal));
        Assert.StartsWith("CROSSSLOT", Error(Enumerable.Range(0, 16)
            .Select(i => c.Command("BLMOVE", "a", $"x{i}", "LEFT", "LEFT", "0.01"))
            .First(r => r.Type == RespPrefix.Error)));
    }
}

public class RelaxedBlockingTests(RelaxedShardedServerFixture fx) : BlockingTests(fx), IClassFixture<RelaxedShardedServerFixture>;
