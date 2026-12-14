using RedisClone.Server;
using RedisClone.Tests.Persistence;
using RedisClone.Tests.Support;
using static RedisClone.Tests.Support.RespAssert;

namespace RedisClone.Tests.Integration;

// The existing suites, rerun against the sharded executor.
public class ShardedTcpProtocolTests(ShardedServerFixture fx) : TcpProtocolTests(fx), IClassFixture<ShardedServerFixture>;

public class ShardedStackExchangeRedisTests(ShardedServerFixture fx) : StackExchangeRedisTests(fx), IClassFixture<ShardedServerFixture>;

public class ShardedPubSubTransactionTests(ShardedServerFixture fx) : PubSubTransactionIntegrationTests(fx), IClassFixture<ShardedServerFixture>;

public class RelaxedTcpProtocolTests(RelaxedShardedServerFixture fx) : TcpProtocolTests(fx), IClassFixture<RelaxedShardedServerFixture>;

public class RelaxedStackExchangeRedisTests(RelaxedShardedServerFixture fx) : StackExchangeRedisTests(fx), IClassFixture<RelaxedShardedServerFixture>;

public class RelaxedShardedExecutorTests(RelaxedShardedServerFixture fx) : ShardedExecutorTests(fx), IClassFixture<RelaxedShardedServerFixture>
{
    [Fact]
    public void Pipelines_are_scattered_and_replies_stay_in_order()
    {
        var ex = (ShardedExecutor)fx.Server.State.Executor;
        long before = ex.ScatteredRuns;
        using var c = new RawClient(fx.Port);
        // Runs of 50 SET+GET pairs over many shards, separated by a keyless command (which ends a run).
        var cmds = Enumerable.Range(0, 2000).SelectMany(i =>
            i % 50 == 49
                ? new[] { new[] { "SET", $"rel:{i}", $"{i}" }, ["GET", $"rel:{i}"], ["SELECT", "0"] }
                : [["SET", $"rel:{i}", $"{i}"], ["GET", $"rel:{i}"]]);
        c.Send(cmds.SelectMany(CommandHarness.Encode).ToArray());
        for (int i = 0; i < 2000; i++)
        {
            Ok(c.Read());
            Assert.Equal($"{i}", Bulk(c.Read()));
            if (i % 50 == 49) Ok(c.Read());
        }

        Assert.True(ex.ScatteredRuns > before);
    }
}

public class ShardedRecoveryTests : RecoveryTests
{
    protected override int ShardCount => 4;
}

/// <summary>Differential scripts with every key behind one hash tag, so multi-key commands stay legal.</summary>
public class ShardedDifferentialTests(ShardedServerFixture ours, RealRedisFixture real)
    : DifferentialTests(ours, real), IClassFixture<ShardedServerFixture>
{
    protected override string[] Adapt(string[] cmd) =>
        cmd.Select(a => a.StartsWith("d:", StringComparison.Ordinal) ? "{d}" + a : a).ToArray();
}

/// <summary>Behaviour specific to the sharded executor: routing, cross-shard commands, atomicity.</summary>
public class ShardedExecutorTests(ShardedServerFixture fx) : IClassFixture<ShardedServerFixture>
{
    private ShardedExecutor Executor => (ShardedExecutor)fx.Server.State.Executor;

    [Fact]
    public void Keys_spread_over_shards_and_global_commands_see_all()
    {
        using var c = new RawClient(fx.Port);
        Ok(c.Command("SELECT", "5"));
        for (int i = 0; i < 1000; i++) Ok(c.Command("SET", $"spread:{i}", "x"));
        Assert.All(Executor.Shards, s => Assert.InRange(s.Databases[5].Count, 150, 350));
        Assert.Equal(1000, Int(c.Command("DBSIZE")));
        Assert.Equal(1000, Array(c.Command("KEYS", "spread:*")).Length);
        Assert.NotNull(Bulk(c.Command("RANDOMKEY")));

        // SCAN walks shard after shard; every key comes back.
        var seen = new HashSet<string>();
        string cursor = "0";
        do
        {
            var r = c.Command("SCAN", cursor, "COUNT", "50");
            cursor = Bulk(r.Items![0])!;
            foreach (var k in Array(r.Items[1])) seen.Add(k!);
        }
        while (cursor != "0");
        Assert.Equal(1000, seen.Count);

        Ok(c.Command("FLUSHDB"));
        Assert.Equal(0, Int(c.Command("DBSIZE")));
        Assert.All(Executor.Shards, s => Assert.Equal(0, s.Databases[5].Count));
    }

    [Fact]
    public void Multi_key_commands_scatter_and_gather()
    {
        using var c = new RawClient(fx.Port);
        Ok(c.Command("SELECT", "6"));
        var keys = Enumerable.Range(0, 20).Select(i => $"mk:{i}").ToArray();
        Ok(c.Command(["MSET", .. keys.SelectMany(k => new[] { k, "v" + k })]));
        Assert.Equal(keys.Select(k => "v" + k).Append(null), Array(c.Command(["MGET", .. keys, "mk:missing"])));
        Assert.Equal(21, Int(c.Command(["EXISTS", .. keys, keys[0]]))); // duplicates count twice
        Assert.Equal(20, Int(c.Command(["TOUCH", .. keys])));
        Assert.Equal(0, Int(c.Command("MSETNX", "mk:new", "1", keys[3], "x")));
        Assert.Null(Bulk(c.Command("GET", "mk:new")));
        Assert.Equal(1, Int(c.Command("MSETNX", "mk:new", "1", "mk:new2", "2")));
        Assert.Equal(10, Int(c.Command(["DEL", .. keys[..10]])));
        Assert.Equal(12, Int(c.Command(["UNLINK", .. keys[10..], "mk:new", "mk:new2", "nope"])));
        Assert.Equal(0, Int(c.Command("DBSIZE")));
    }

    [Fact]
    public void Cross_shard_commands_need_hash_tags()
    {
        using var c = new RawClient(fx.Port);
        // Find two keys on different shards.
        string a = "xs:a", b = Enumerable.Range(0, 100).Select(i => $"xs:b{i}").First(k => Executor.ShardFor("xs:a"u8) != Executor.ShardFor(System.Text.Encoding.ASCII.GetBytes(k)));
        c.Command("SADD", a, "1");
        c.Command("SADD", b, "2");
        Assert.StartsWith("CROSSSLOT", Error(c.Command("SUNIONSTORE", "xs:dest", a, b)));
        Assert.StartsWith("CROSSSLOT", Error(c.Command("RENAME", a, b)));

        c.Command("SADD", "{xs}a", "1");
        c.Command("SADD", "{xs}b", "2");
        Assert.Equal(2, Int(c.Command("SUNIONSTORE", "{xs}dest", "{xs}a", "{xs}b")));
        Ok(c.Command("RENAME", "{xs}a", "{xs}c"));
        Assert.Equal(["1"], Array(c.Command("SMEMBERS", "{xs}c")));
    }

    [Fact]
    public void Pipeline_across_shards_keeps_per_client_order()
    {
        using var c = new RawClient(fx.Port);
        var cmds = new List<string[]>();
        for (int i = 0; i < 300; i++)
        {
            string k = $"order:{i % 7}";
            cmds.Add(["SET", k, i.ToString()]);
            cmds.Add(["GET", k]);
            cmds.Add(["MGET", "order:0", "order:1", "order:2", "order:3", "order:4", "order:5", "order:6"]);
        }

        c.Send(cmds.SelectMany(CommandHarness.Encode).ToArray());
        var expected = new string?[7];
        for (int i = 0; i < 300; i++)
        {
            Ok(c.Read());
            expected[i % 7] = i.ToString();
            Assert.Equal(i.ToString(), Bulk(c.Read()));
            Assert.Equal(expected, Array(c.Read())); // sees exactly the writes before it in the pipeline
        }
    }

    [Fact]
    public async Task Cross_shard_mset_is_atomic_for_concurrent_readers()
    {
        var ct = TestContext.Current.CancellationToken;
        var keys = Enumerable.Range(0, 8).Select(i => $"atomic:{i}").ToArray(); // spread over shards
        using (var init = new RawClient(fx.Port)) Ok(init.Command(["MSET", .. keys.SelectMany(k => new[] { k, "0" })]));

        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var writer = Task.Run(() =>
        {
            using var w = new RawClient(fx.Port);
            for (int v = 1; v <= 3000; v++) Ok(w.Command(["MSET", .. keys.SelectMany(k => new[] { k, v.ToString() })]));
            stop.Cancel();
        }, ct);

        var readers = Enumerable.Range(0, 3).Select(_ => Task.Run(() =>
        {
            using var r = new RawClient(fx.Port);
            int checks = 0;
            while (!stop.IsCancellationRequested)
            {
                var values = Array(r.Command(["MGET", .. keys]));
                Assert.True(values.Distinct().Count() == 1, $"torn read: {string.Join(',', values)}");
                checks++;
            }

            return checks;
        }, ct)).ToArray();

        await writer;
        Assert.All(await Task.WhenAll(readers), n => Assert.True(n > 0));
    }

    [Fact]
    public async Task Concurrent_increments_across_shards_are_exact()
    {
        var ct = TestContext.Current.CancellationToken;
        using (var c = new RawClient(fx.Port)) c.Command("DEL", "cnt:0", "cnt:1", "cnt:2", "cnt:3", "cnt:4", "cnt:5");
        await Task.WhenAll(Enumerable.Range(0, 8).Select(t => Task.Run(() =>
        {
            using var c = new RawClient(fx.Port);
            var pipe = Enumerable.Range(0, 600).SelectMany(i => CommandHarness.Encode("INCR", $"cnt:{i % 6}")).ToArray();
            c.Send(pipe);
            for (int i = 0; i < 600; i++) c.Read();
        }, ct)));
        using var check = new RawClient(fx.Port);
        Assert.Equal(Enumerable.Repeat("800", 6), Array(check.Command("MGET", "cnt:0", "cnt:1", "cnt:2", "cnt:3", "cnt:4", "cnt:5")));
    }

    [Fact]
    public void Transactions_and_watch_span_shards()
    {
        using var a = new RawClient(fx.Port);
        using var b = new RawClient(fx.Port);
        var keys = Enumerable.Range(0, 6).Select(i => $"tx:{i}").ToArray();
        Ok(a.Command("MULTI"));
        foreach (var k in keys) Assert.Equal("QUEUED", Simple(a.Command("INCRBY", k, "5")));
        Assert.Equal("QUEUED", Simple(a.Command(["MGET", .. keys])));
        Assert.Equal("QUEUED", Simple(a.Command("SUNIONSTORE", "tx:dest", keys[0], keys[1])));
        var result = a.Command("EXEC");
        Assert.Equal(8, result.Items!.Length);
        Assert.Equal(Enumerable.Repeat("5", 6), Array(result.Items[6]));
        Assert.StartsWith("CROSSSLOT", Error(result.Items[7]));

        Ok(a.Command(["WATCH", .. keys]));
        Ok(b.Command("SET", keys[4], "changed")); // a write on whichever shard owns tx:4
        Ok(a.Command("MULTI"));
        a.Command("SET", keys[0], "mine");
        Nil(a.Command("EXEC"));
        Assert.Equal("5", Bulk(a.Command("GET", keys[0])));
    }

    [Fact]
    public void Commandstats_are_summed_over_shards()
    {
        using var c = new RawClient(fx.Port);
        Ok(c.Command("CONFIG", "RESETSTAT"));
        for (int i = 0; i < 40; i++) c.Command("GET", $"stat:{i}");
        Assert.Contains("cmdstat_get:calls=40,", Bulk(c.Command("INFO", "commandstats")));
    }
}
