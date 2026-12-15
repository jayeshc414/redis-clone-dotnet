using System.Diagnostics;
using RedisClone.Network;
using RedisClone.Server;
using RedisClone.Tests.Persistence;
using RedisClone.Tests.Support;
using static RedisClone.Tests.Support.RespAssert;

namespace RedisClone.Tests.Replication;

/// <summary>Real primaries and replicas over TCP in one process.</summary>
public class ReplicationTests : IAsyncDisposable
{
    private readonly List<RedisServer> _servers = [];
    private readonly List<RawClient> _clients = [];

    /// <summary>Overridden to rerun everything on sharded executors.</summary>
    protected virtual int ShardCount => 0;

    public async ValueTask DisposeAsync()
    {
        foreach (var c in _clients) c.Dispose();
        foreach (var s in Enumerable.Reverse(_servers)) await s.DisposeAsync();
        GC.SuppressFinalize(this);
    }

    private async Task<(RedisServer Server, RawClient Client)> Start(int? replicaOf = null, TimeProvider? time = null)
    {
        var cfg = new ServerConfig
        {
            Mode = ShardCount > 0 ? ExecutionMode.Sharded : ExecutionMode.Single,
            Shards = Math.Max(1, ShardCount),
            Port = 0,
            Bind = "127.0.0.1",
            Dir = Directory.CreateTempSubdirectory("rc-repl-").FullName,
            ReplicaOf = replicaOf is { } p ? $"127.0.0.1 {p}" : null,
        };
        var s = new RedisServer(cfg, time);
        await s.StartAsync();
        _servers.Add(s);
        var c = new RawClient(s.LocalEndPoint!.Port);
        _clients.Add(c);
        return (s, c);
    }

    private static int Port(RedisServer s) => s.LocalEndPoint!.Port;

    private static string Info(RawClient c, string field)
    {
        var info = Bulk(c.Command("INFO", "replication", "stats"))!;
        var line = info.Split("\r\n").FirstOrDefault(l => l.StartsWith(field + ":", StringComparison.Ordinal));
        return line?[(field.Length + 1)..] ?? "";
    }

    private static async Task Until(Func<bool> condition, string what, int timeoutMs = 10_000)
    {
        var sw = Stopwatch.StartNew();
        while (!condition())
        {
            if (sw.ElapsedMilliseconds > timeoutMs) throw new TimeoutException($"timed out waiting for {what}");
            await Task.Delay(20);
        }
    }

    private static Task LinkUp(RawClient replica) => Until(() => Info(replica, "master_link_status") == "up", "replica link up");

    /// <summary>Waits until the replica has applied everything the primary produced so far.</summary>
    private static async Task CaughtUp(RawClient primary, RawClient replica)
    {
        await LinkUp(replica);
        await Until(() => Info(replica, "slave_repl_offset") == Info(primary, "master_repl_offset"), "replica offset to match the primary");
    }

    [Fact]
    public async Task Full_sync_then_stream_produces_identical_dataset()
    {
        var (_, pc) = await Start();
        RecoveryTests.Workload(pc, 1); // data that must arrive through the snapshot
        var (primary, _) = (_servers[0], pc);
        var (_, rc) = await Start(Port(primary));
        await CaughtUp(pc, rc);
        Assert.Equal(RecoveryTests.Dump(pc), RecoveryTests.Dump(rc));

        RecoveryTests.Workload(pc, 2); // and data that must arrive through the stream
        await CaughtUp(pc, rc);
        Assert.Equal(RecoveryTests.Dump(pc), RecoveryTests.Dump(rc));
        Assert.Equal("1", Info(pc, "connected_slaves"));
        Assert.Equal("1", Info(pc, "sync_full"));
        Assert.Equal(Info(pc, "master_replid"), Info(rc, "master_replid"));
    }

    [Fact]
    public async Task Pops_served_to_blocked_clients_replicate_as_plain_pops()
    {
        var (primary, pc) = await Start();
        var (_, rc) = await Start(Port(primary));
        await LinkUp(rc);
        BlockingWorkload.Run(Port(primary));
        await CaughtUp(pc, rc);
        Assert.Equal(RecoveryTests.Dump(pc), RecoveryTests.Dump(rc));
        Assert.Equal(["b"], Array(rc.Command("LRANGE", "{bw}q", "0", "-1")));
    }

    [Fact]
    public async Task Streams_and_consumer_groups_replicate_deterministically()
    {
        var (primary, pc) = await Start();
        pc.Command("XADD", "{sw}early", "1-1", "a", "1"); // reaches the replica through the full sync
        var (_, rc) = await Start(Port(primary));
        await LinkUp(rc);
        StreamWorkload.Run(Port(primary));
        await CaughtUp(pc, rc);
        Assert.Equal(RecoveryTests.Dump(pc), RecoveryTests.Dump(rc));

        // XREAD BLOCK is a read: it may wait on a replica, and the replicated XADD serves it.
        using var w = new RawClient(Port(_servers[1]));
        w.Send(CommandHarness.Encode("XREAD", "BLOCK", "0", "STREAMS", "{sw}s", "$"));
        await Until(() => Bulk(rc.Command("INFO", "clients"))!.Contains("blocked_clients:1\r\n", StringComparison.Ordinal), "replica waiter");
        var id = Bulk(pc.Command("XADD", "{sw}s", "*", "n", "to-replica"));
        Assert.Equal(id, w.Read().Items![0].Items![1].Items![0].Items![0].AsString());
        Assert.StartsWith("READONLY", Error(rc.Command("XREADGROUP", "GROUP", "g", "c", "STREAMS", "{sw}s", ">")));
    }

    [Fact]
    public async Task Replicas_refuse_blocking_pops_like_any_write()
    {
        var (primary, _) = await Start();
        var (_, rc) = await Start(Port(primary));
        await LinkUp(rc);
        Assert.StartsWith("READONLY", Error(rc.Command("BLPOP", "rq", "0")));
        Assert.StartsWith("READONLY", Error(rc.Command("BZPOPMIN", "rz", "0")));
    }

    [Fact]
    public async Task Replica_is_read_only_and_reports_its_role()
    {
        var (primary, pc) = await Start();
        var (_, rc) = await Start(Port(primary));
        await LinkUp(rc);
        Assert.StartsWith("READONLY", Error(rc.Command("SET", "k", "v")));
        Assert.Equal("slave", Info(rc, "role"));
        var role = Array(rc.Command("ROLE"));
        Assert.Equal("slave", role[0]);
        Assert.Equal("connected", role[3]);
        await Until(() => Array(pc.Command("ROLE")) is { Length: 3 }, "role");
        Assert.Equal("master", Array(pc.Command("ROLE"))[0]);
        Assert.StartsWith("ERR WAIT cannot be used with replica", Error(rc.Command("WAIT", "0", "0")));
    }

    [Fact]
    public async Task Wait_counts_acknowledging_replicas_and_times_out()
    {
        var (primary, pc) = await Start();
        Assert.Equal(0, Int(pc.Command("WAIT", "1", "50"))); // no replicas: timeout path returns 0
        var (_, rc) = await Start(Port(primary));
        await LinkUp(rc);
        Ok(pc.Command("SET", "w", "1"));
        Assert.Equal(1, Int(pc.Command("WAIT", "1", "5000")));
        Assert.Equal("1", Bulk(rc.Command("GET", "w"))); // WAIT returned → the replica has applied it

        var sw = Stopwatch.StartNew();
        Assert.Equal(1, Int(pc.Command("WAIT", "2", "200"))); // only one replica exists
        Assert.InRange(sw.ElapsedMilliseconds, 150, 5000);

        // A command pipelined behind WAIT is answered after it, in order.
        pc.Send("*3\r\n$3\r\nSET\r\n$1\r\nw\r\n$1\r\n2\r\n*3\r\n$4\r\nWAIT\r\n$1\r\n1\r\n$4\r\n5000\r\n*2\r\n$3\r\nGET\r\n$1\r\nw\r\n");
        Ok(pc.Read());
        Assert.Equal(1, Int(pc.Read()));
        Assert.Equal("2", Bulk(pc.Read()));
    }

    [Fact]
    public async Task Replica_never_expires_keys_on_its_own()
    {
        var replicaClock = new FakeTime();
        var (primary, pc) = await Start();
        var (_, rc) = await Start(Port(primary), replicaClock);
        await LinkUp(rc);
        long at = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() + 3_600_000;
        Ok(pc.Command("SET", "ttl", "v", "PXAT", at.ToString()));
        await CaughtUp(pc, rc);

        // The replica's clock says the key is long gone: reads hide it, but it is not deleted...
        replicaClock.Advance(TimeSpan.FromDays(1000));
        Assert.Null(Bulk(rc.Command("GET", "ttl")));
        Assert.Equal(-2, Int(rc.Command("TTL", "ttl")));
        Assert.Equal(1, Int(rc.Command("DBSIZE")));

        // ...and a write from the primary still sees it (it is alive there).
        Assert.Equal(2, Int(pc.Command("APPEND", "ttl", "2")));
        await CaughtUp(pc, rc);
        replicaClock.Advance(TimeSpan.Zero);
        Assert.Equal(1, Int(rc.Command("DBSIZE")));
        await CaughtUp(pc, rc);
        Assert.Equal(1, Int(rc.Command("DBSIZE")));

        // Only the primary's DEL removes it.
        Assert.Equal(1, Int(pc.Command("DEL", "ttl")));
        await CaughtUp(pc, rc);
        Assert.Equal(0, Int(rc.Command("DBSIZE")));
    }

    [Fact]
    public async Task Dropped_link_resumes_with_partial_resync()
    {
        var (primary, pc) = await Start();
        var (_, rc) = await Start(Port(primary));
        RecoveryTests.Workload(pc, 3, 200);
        await CaughtUp(pc, rc);

        var replicaLine = Bulk(pc.Command("CLIENT", "LIST"))!.Split('\n').Single(l => l.Contains("flags=S", StringComparison.Ordinal));
        var id = replicaLine.Split(' ')[0]["id=".Length..];
        Assert.Equal(1, Int(pc.Command("CLIENT", "KILL", "ID", id)));
        RecoveryTests.Workload(pc, 4, 200); // written while the replica is (probably) away: served from the backlog

        await Until(() => Info(pc, "sync_partial_ok") == "1", "a partial resync");
        await CaughtUp(pc, rc);
        Assert.Equal("1", Info(pc, "sync_full"));
        Assert.Equal(RecoveryTests.Dump(pc), RecoveryTests.Dump(rc));
    }

    [Fact]
    public async Task Promoted_replica_accepts_its_sibling_with_partial_resync()
    {
        var (primary, pc) = await Start();
        var (r1, r1c) = await Start(Port(primary));
        var (_, r2c) = await Start(Port(primary));
        RecoveryTests.Workload(pc, 5, 300);
        await CaughtUp(pc, r1c);
        await CaughtUp(pc, r2c);
        string oldId = Info(pc, "master_replid");

        // Failover: r1 becomes the primary, r2 follows it.
        Ok(r1c.Command("REPLICAOF", "NO", "ONE"));
        Assert.Equal("master", Info(r1c, "role"));
        Assert.Equal(oldId, Info(r1c, "master_replid2"));
        Ok(r2c.Command("REPLICAOF", "127.0.0.1", Port(r1).ToString()));
        await LinkUp(r2c);
        Assert.Equal("1", Info(r1c, "sync_partial_ok")); // same history: no snapshot transfer
        Assert.Equal("0", Info(r1c, "sync_full"));

        RecoveryTests.Workload(r1c, 6, 300);
        await CaughtUp(r1c, r2c);
        Assert.Equal(RecoveryTests.Dump(r1c), RecoveryTests.Dump(r2c));
        Assert.Equal(Info(r1c, "master_replid"), Info(r2c, "master_replid"));
    }

    [Fact]
    public async Task Replica_switching_to_an_unrelated_primary_does_a_full_resync()
    {
        var (p1, p1c) = await Start();
        var (p2, p2c) = await Start();
        Ok(p1c.Command("SET", "from", "p1"));
        Ok(p2c.Command("SET", "from", "p2"));
        Ok(p2c.Command("SET", "only", "p2"));
        var (_, rc) = await Start(Port(p1));
        await CaughtUp(p1c, rc);
        Assert.Equal("p1", Bulk(rc.Command("GET", "from")));

        Ok(rc.Command("REPLICAOF", "127.0.0.1", Port(p2).ToString()));
        await Until(() => Bulk(rc.Command("GET", "only")) == "p2", "data from the new primary");
        Assert.Equal("p2", Bulk(rc.Command("GET", "from")));
        Assert.Equal(1, Int(p2c.Command("EXISTS", "only")));
        Assert.Equal("1", Info(p2c, "sync_full"));
    }

    [Fact]
    public async Task Primary_turned_replica_drops_its_own_replicas()
    {
        var (a, ac) = await Start();
        var (_, rc) = await Start(Port(a));
        await LinkUp(rc);
        var (b, _) = await Start();
        Ok(ac.Command("REPLICAOF", "127.0.0.1", Port(b).ToString()));
        await Until(() => Info(ac, "connected_slaves") == "0", "replicas dropped");
        Assert.Equal("slave", Info(ac, "role"));
    }

    [Fact]
    public async Task Replica_with_aof_persists_the_replicated_dataset()
    {
        var (primary, pc) = await Start();
        RecoveryTests.Workload(pc, 7, 200);
        var dir = Directory.CreateTempSubdirectory("rc-repl-aof-").FullName;
        var cfg = new ServerConfig
        {
            Mode = ShardCount > 0 ? ExecutionMode.Sharded : ExecutionMode.Single,
            Shards = Math.Max(1, ShardCount),
            Port = 0,
            Bind = "127.0.0.1",
            Dir = dir,
            AppendOnly = true,
            ReplicaOf = $"127.0.0.1 {Port(primary)}",
        };
        string expected;
        await using (var replica = new RedisServer(cfg))
        {
            await replica.StartAsync();
            using var rc = new RawClient(replica.LocalEndPoint!.Port);
            await CaughtUp(pc, rc);
            RecoveryTests.Workload(pc, 8, 200);
            await CaughtUp(pc, rc);
            expected = RecoveryTests.Dump(pc);
            Assert.Equal(expected, RecoveryTests.Dump(rc));
        }

        // Restart the replica on its own: the AOF (rewritten after the full sync, then appended) has it all.
        var standalone = new ServerConfig
        {
            Mode = cfg.Mode,
            Shards = cfg.Shards,
            Port = 0,
            Bind = "127.0.0.1",
            Dir = dir,
            AppendOnly = true,
        };
        await using var restarted = new RedisServer(standalone);
        await restarted.StartAsync();
        using var c = new RawClient(restarted.LocalEndPoint!.Port);
        Assert.Equal(expected, RecoveryTests.Dump(c));
    }
}

public class ShardedReplicationTests : ReplicationTests
{
    protected override int ShardCount => 3;
}
