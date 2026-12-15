using System.Text;
using RedisClone.Network;
using RedisClone.Persistence;
using RedisClone.Server;
using RedisClone.Tests.Support;
using static RedisClone.Tests.Support.RespAssert;

namespace RedisClone.Tests.Persistence;

/// <summary>Stop/restart (and simulated crash) recovery against real servers in a temp directory.</summary>
public class RecoveryTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("rc-recovery-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch (IOException) { }
    }

    /// <summary>Overridden to rerun every recovery scenario on the sharded executor.</summary>
    protected virtual int ShardCount => 0;

    private ServerConfig Config(string? dir = null, bool aof = true, string save = "", AppendFsync fsync = AppendFsync.EverySec) => new()
    {
        Mode = ShardCount > 0 ? ExecutionMode.Sharded : ExecutionMode.Single,
        Shards = Math.Max(1, ShardCount),
        Port = 0,
        Bind = "127.0.0.1",
        Dir = dir ?? _dir,
        AppendOnly = aof,
        AppendFsync = fsync,
        SaveRules = save,
    };

    private static async Task<RedisServer> Start(ServerConfig cfg)
    {
        var s = new RedisServer(cfg);
        await s.StartAsync();
        return s;
    }

    /// <summary>A canonical text dump of every database, for before/after comparison.</summary>
    internal static string Dump(RawClient c)
    {
        var sb = new StringBuilder();
        for (int db = 0; db < 16; db++)
        {
            Ok(c.Command("SELECT", db.ToString()));
            var keys = Array(c.Command("KEYS", "*")).OrderBy(k => k, StringComparer.Ordinal).ToList();
            foreach (var k in keys)
            {
                var type = Simple(c.Command("TYPE", k!));
                string value = type switch
                {
                    "string" => Bulk(c.Command("GET", k!))!,
                    "list" => string.Join(",", Array(c.Command("LRANGE", k!, "0", "-1"))),
                    "hash" => string.Join(",", Pairs(Array(c.Command("HGETALL", k!)))),
                    "set" => string.Join(",", Array(c.Command("SMEMBERS", k!)).Order(StringComparer.Ordinal)),
                    "zset" => string.Join(",", Array(c.Command("ZRANGE", k!, "0", "-1", "WITHSCORES"))),
                    "stream" => StreamText(c.Command("XINFO", "STREAM", k!, "FULL", "COUNT", "0")),
                    _ => "?",
                };
                long pttl = Int(c.Command("PEXPIRETIME", k!));
                sb.Append(db).Append(' ').Append(k).Append(' ').Append(type).Append(' ').Append(value).Append(" exp=").Append(pttl).Append('\n');
            }
        }

        Ok(c.Command("SELECT", "0"));
        return sb.ToString();
    }

    /// <summary>
    /// XINFO STREAM FULL as text, without what legitimately differs between a server and its reloaded copy
    /// or replica: consumers' seen/active times (set by the local clock) and the radix-tree sizes.
    /// </summary>
    internal static string StreamText(RedisClone.Protocol.RespValue v)
    {
        if (v.Items is not { } items) return v.ToString();
        var parts = new List<string>();
        for (int i = 0; i < items.Length; i++)
        {
            if (i + 1 < items.Length && items[i].AsString() is "seen-time" or "active-time" or "radix-tree-keys" or "radix-tree-nodes")
            {
                i++;
                continue;
            }

            parts.Add(StreamText(items[i]));
        }

        return "[" + string.Join(" ", parts) + "]";
    }

    private static IEnumerable<string> Pairs(string?[] flat) =>
        Enumerable.Range(0, flat.Length / 2).Select(i => $"{flat[2 * i]}={flat[(2 * i) + 1]}").Order(StringComparer.Ordinal);

    internal static void Workload(RawClient c, int seed, int n = 400)
    {
        var rnd = new Random(seed);
        for (int i = 0; i < n; i++)
        {
            string k = $"k{rnd.Next(40)}";
            switch (rnd.Next(14))
            {
                case 0: c.Command("SET", "s:" + k, $"v{i}"); break;
                case 1: c.Command("INCRBY", "n:" + k, rnd.Next(-5, 10).ToString()); break;
                case 2: c.Command("INCRBYFLOAT", "f:" + k, "0.1"); break;
                case 3: c.Command("RPUSH", "l:" + k, $"e{i}", $"e{i + 1}"); break;
                case 4: c.Command("LPOP", "l:" + k); break;
                case 5: c.Command("HSET", "h:" + k, $"f{rnd.Next(5)}", $"{i}"); break;
                case 6: c.Command("SADD", "set:" + k, $"m{rnd.Next(20)}"); break;
                case 7: c.Command("SPOP", "set:" + k); break; // random: must replay as SREM of what was popped
                case 8: c.Command("ZADD", "z:" + k, rnd.Next(100).ToString(), $"m{rnd.Next(10)}"); break;
                case 9: c.Command("ZINCRBY", "z:" + k, "1.5", $"m{rnd.Next(10)}"); break;
                case 10: c.Command("SET", "t:" + k, "x", "EX", "1000"); break; // relative TTL → absolute on replay
                case 11: c.Command("EXPIRE", "s:" + k, "5000"); break;
                case 12:
                    c.Command("MULTI");
                    c.Command("INCR", "tx");
                    c.Command("RPUSH", "txlog", $"{i}");
                    c.Command("EXEC");
                    break;
                case 13:
                    c.Command("SELECT", "1");
                    c.Command("SET", k, $"{i}");
                    c.Command("SELECT", "0");
                    break;
            }
        }

        c.Command("DEL", "s:k1", "l:k2");
        c.Command("RENAME", "h:k3", "h:renamed");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Streams_and_consumer_groups_survive_a_restart(bool aof)
    {
        string before;
        var s1 = await Start(Config(aof: aof));
        StreamWorkload.Run(s1.LocalEndPoint!.Port);
        using (var c = new RawClient(s1.LocalEndPoint!.Port))
        {
            before = Dump(c);
            if (!aof) Ok(c.Command("SAVE"));
        }

        await s1.DisposeAsync();
        var s2 = await Start(Config(aof: aof));
        using (var c = new RawClient(s2.LocalEndPoint!.Port))
        {
            Assert.Equal(before, Dump(c));
            if (aof)
            {
                c.Command("BGREWRITEAOF"); // the rewrite stores streams in the snapshot-format base file
                await WaitForRewrite(c);
            }
        }

        await s2.DisposeAsync();
        await using var s3 = await Start(Config(aof: aof));
        using var c3 = new RawClient(s3.LocalEndPoint!.Port);
        Assert.Equal(before, Dump(c3));
        Assert.Contains("stream", before, StringComparison.Ordinal);
    }

    private static async Task WaitForRewrite(RawClient c)
    {
        for (int i = 0; i < 500; i++)
        {
            var info = Bulk(c.Command("INFO", "persistence"))!;
            if (info.Contains("aof_rewrite_in_progress:0", StringComparison.Ordinal) && info.Contains("aof_last_bgrewrite_status:ok", StringComparison.Ordinal)) return;
            await Task.Delay(20);
        }

        throw new TimeoutException("AOF rewrite did not finish");
    }

    [Fact]
    public async Task Pops_served_to_blocked_clients_survive_an_aof_restart()
    {
        string before;
        var s1 = await Start(Config());
        BlockingWorkload.Run(s1.LocalEndPoint!.Port);
        using (var c = new RawClient(s1.LocalEndPoint!.Port)) before = Dump(c);
        await s1.DisposeAsync();

        await using var s2 = await Start(Config());
        using var c2 = new RawClient(s2.LocalEndPoint!.Port);
        Assert.Equal(before, Dump(c2));
        Assert.Contains("{bw}dst list z,x", before, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Aof_restart_recovers_identical_dataset()
    {
        string before;
        var s1 = await Start(Config());
        using (var c = new RawClient(s1.LocalEndPoint!.Port))
        {
            Workload(c, 1);
            before = Dump(c);
        }

        await s1.DisposeAsync();
        Assert.True(File.Exists(Path.Combine(_dir, "appendonlydir", "appendonly.aof.manifest")));

        var s2 = await Start(Config());
        using (var c = new RawClient(s2.LocalEndPoint!.Port))
        {
            Assert.Equal(before, Dump(c));
            Workload(c, 2); // keep writing into the same AOF after the restart
            before = Dump(c);
        }

        await s2.DisposeAsync();
        await using var s3 = await Start(Config());
        using var c3 = new RawClient(s3.LocalEndPoint!.Port);
        Assert.Equal(before, Dump(c3));
    }

    [Fact]
    public async Task Rewrite_while_writing_then_restart()
    {
        string before;
        var s1 = await Start(Config());
        int port = s1.LocalEndPoint!.Port;
        using (var c = new RawClient(port))
        {
            Workload(c, 3);
            using var cts = new CancellationTokenSource();
            var writer = Task.Run(() =>
            {
                using var w = new RawClient(port);
                long i = 0;
                while (!cts.IsCancellationRequested) w.Command("INCR", $"counter:{i++ % 50}");
            }, TestContext.Current.CancellationToken);

            Assert.Equal("Background append only file rewriting started", Simple(c.Command("BGREWRITEAOF")));
            s1.State.Persistence!.WaitForBackgroundWork();
            Workload(c, 4);
            Assert.Equal("Background append only file rewriting started", Simple(c.Command("BGREWRITEAOF")));
            s1.State.Persistence!.WaitForBackgroundWork();
            cts.Cancel();
            await writer;
            before = Dump(c);
            var info = Bulk(c.Command("INFO", "persistence"))!;
            Assert.Contains("aof_rewrites:2", info);
            Assert.Contains("aof_last_bgrewrite_status:ok", info);
        }

        await s1.DisposeAsync();

        // Two rewrites: the manifest is one base + one incr, and the old generations are gone.
        var aofDir = Path.Combine(_dir, "appendonlydir");
        var manifest = AofManifest.Parse(File.ReadAllText(Path.Combine(aofDir, "appendonly.aof.manifest")));
        Assert.Equal(3, manifest.Base!.Seq);
        Assert.Equal(3, Assert.Single(manifest.Incrs).Seq);
        Assert.Equal(
            ["appendonly.aof.3.base.rcdb", "appendonly.aof.3.incr.aof", "appendonly.aof.manifest"],
            Directory.GetFiles(aofDir).Select(Path.GetFileName).Order(StringComparer.Ordinal));

        await using var s2 = await Start(Config());
        using var c2 = new RawClient(s2.LocalEndPoint!.Port);
        Assert.Equal(before, Dump(c2));
    }

    [Fact]
    public async Task Crash_with_torn_last_write_recovers_acknowledged_data()
    {
        // appendfsync always: every acknowledged write is in the file before the reply is sent.
        var s1 = await Start(Config(fsync: AppendFsync.Always));
        using (var c = new RawClient(s1.LocalEndPoint!.Port))
        {
            for (int i = 0; i < 100; i++) Ok(c.Command("SET", $"key{i}", $"{i}"));
        }

        // "Crash": copy the files while the server is still running (no shutdown fsync, no final save),
        // then simulate a torn write by appending half a command.
        var crashDir = Directory.CreateTempSubdirectory("rc-crash-").FullName;
        try
        {
            var aofSrc = Path.Combine(_dir, "appendonlydir");
            var aofDst = Directory.CreateDirectory(Path.Combine(crashDir, "appendonlydir")).FullName;
            foreach (var f in Directory.GetFiles(aofSrc)) File.Copy(f, Path.Combine(aofDst, Path.GetFileName(f)));
            var incr = Directory.GetFiles(aofDst, "*.incr.aof").Single();
            long goodLength = new FileInfo(incr).Length;
            File.AppendAllText(incr, "*3\r\n$3\r\nSET\r\n$4\r\ntorn\r\n$10\r\nhal");

            await using var s2 = await Start(Config(crashDir, fsync: AppendFsync.Always));
            using var c2 = new RawClient(s2.LocalEndPoint!.Port);
            Assert.Equal(100, Int(c2.Command("DBSIZE")));
            Assert.Equal("99", Bulk(c2.Command("GET", "key99")));
            Assert.Equal(goodLength, new FileInfo(incr).Length); // the torn tail was cut off
            Ok(c2.Command("SET", "after", "crash"));            // and appending continues cleanly
        }
        finally
        {
            await s1.DisposeAsync();
            Directory.Delete(crashDir, recursive: true);
        }
    }

    [Fact]
    public async Task Truncated_aof_refuses_to_start_when_not_allowed()
    {
        var s1 = await Start(Config());
        using (var c = new RawClient(s1.LocalEndPoint!.Port)) Ok(c.Command("SET", "a", "1"));
        await s1.DisposeAsync();
        var incr = Directory.GetFiles(Path.Combine(_dir, "appendonlydir"), "*.incr.aof").Single();
        File.AppendAllText(incr, "*2\r\n$3\r\nDEL");

        var cfg = Config();
        cfg.AofLoadTruncated = false;
        var s2 = new RedisServer(cfg);
        await Assert.ThrowsAsync<AofFormatException>(s2.StartAsync);
        await s2.DisposeAsync();
    }

    [Fact]
    public async Task Snapshot_save_and_restart_without_aof()
    {
        string before;
        var s1 = await Start(Config(aof: false));
        using (var c = new RawClient(s1.LocalEndPoint!.Port))
        {
            Workload(c, 5);
            long last = Int(c.Command("LASTSAVE"));
            Ok(c.Command("SAVE"));
            Assert.True(Int(c.Command("LASTSAVE")) >= last);
            Assert.Contains("rdb_changes_since_last_save:0", Bulk(c.Command("INFO", "persistence")));
            c.Command("SET", "after-save", "lost"); // not in the snapshot, and no save rules → not saved at shutdown
            before = Dump(c).Replace("0 after-save string lost exp=-1\n", "");
        }

        await s1.DisposeAsync();
        await using var s2 = await Start(Config(aof: false));
        using var c2 = new RawClient(s2.LocalEndPoint!.Port);
        Assert.Equal(before, Dump(c2));
    }

    [Fact]
    public async Task Bgsave_and_shutdown_save_with_save_rules()
    {
        var s1 = await Start(Config(aof: false, save: "3600 1"));
        using (var c = new RawClient(s1.LocalEndPoint!.Port))
        {
            Ok(c.Command("SET", "a", "1"));
            Assert.Equal("Background saving started", Simple(c.Command("BGSAVE")));
            s1.State.Persistence!.WaitForBackgroundWork();
            Assert.Contains("rdb_last_bgsave_status:ok", Bulk(c.Command("INFO", "persistence")));
            Ok(c.Command("SET", "b", "2")); // only saved by the shutdown save
        }

        await s1.DisposeAsync(); // save rules configured → final snapshot on shutdown
        await using var s2 = await Start(Config(aof: false, save: "3600 1"));
        using var c2 = new RawClient(s2.LocalEndPoint!.Port);
        Assert.Equal("2", Bulk(c2.Command("GET", "b")));
    }

    [Fact]
    public async Task Shutdown_command_nosave_and_save()
    {
        var s1 = await Start(Config(aof: false, save: "3600 1"));
        using (var c = new RawClient(s1.LocalEndPoint!.Port))
        {
            Ok(c.Command("SET", "a", "1"));
            c.Send(CommandHarness.Encode("SHUTDOWN", "NOSAVE"));
            Assert.True(c.IsClosedByServer());
        }

        await s1.Stopped.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
        Assert.False(File.Exists(Path.Combine(_dir, "dump.rcdb")));

        var s2 = await Start(Config(aof: false));
        using (var c = new RawClient(s2.LocalEndPoint!.Port))
        {
            Ok(c.Command("SET", "a", "1"));
            c.Send(CommandHarness.Encode("SHUTDOWN", "SAVE"));
            Assert.True(c.IsClosedByServer());
        }

        await s2.Stopped.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
        Assert.True(File.Exists(Path.Combine(_dir, "dump.rcdb")));
    }

    [Fact]
    public async Task Enabling_aof_at_runtime_and_expiry_is_logged_as_del()
    {
        var s1 = await Start(Config(aof: false));
        using (var c = new RawClient(s1.LocalEndPoint!.Port))
        {
            Ok(c.Command("SET", "old", "data"));
            Ok(c.Command("CONFIG", "SET", "appendonly", "yes"));
            s1.State.Persistence!.WaitForBackgroundWork();
            Ok(c.Command("SET", "new", "data"));
            Ok(c.Command("SET", "short", "lived", "PX", "50"));
            var deadline = DateTime.UtcNow.AddSeconds(10);
            while (Int(c.Command("EXISTS", "short")) == 1 || Int(c.Command("DBSIZE")) != 2)
            {
                Assert.True(DateTime.UtcNow < deadline);
                await Task.Delay(20, TestContext.Current.CancellationToken);
            }
        }

        await s1.DisposeAsync();
        var incr = File.ReadAllText(Directory.GetFiles(Path.Combine(_dir, "appendonlydir"), "*.incr.aof").Single());
        Assert.Contains("$3\r\nDEL\r\n$5\r\nshort\r\n", incr);
        Assert.DoesNotContain("old", incr); // that one lives in the BASE

        await using var s2 = await Start(Config(aof: true));
        using var c2 = new RawClient(s2.LocalEndPoint!.Port);
        Assert.Equal("data", Bulk(c2.Command("GET", "old")));
        Assert.Equal("data", Bulk(c2.Command("GET", "new")));
        Assert.Equal(2, Int(c2.Command("DBSIZE")));
    }

    [Fact]
    public async Task Aof_takes_precedence_and_snapshot_seeds_a_new_aof()
    {
        var s1 = await Start(Config(aof: false));
        using (var c = new RawClient(s1.LocalEndPoint!.Port))
        {
            Ok(c.Command("SET", "from", "snapshot"));
            Ok(c.Command("SAVE"));
        }

        await s1.DisposeAsync();
        // First start with appendonly yes: no AOF yet, so the snapshot is loaded and becomes the BASE.
        var s2 = await Start(Config(aof: true));
        using (var c = new RawClient(s2.LocalEndPoint!.Port)) Assert.Equal("snapshot", Bulk(c.Command("GET", "from")));
        await s2.DisposeAsync();
        File.Delete(Path.Combine(_dir, "dump.rcdb"));
        await using var s3 = await Start(Config(aof: true));
        using var c3 = new RawClient(s3.LocalEndPoint!.Port);
        Assert.Equal("snapshot", Bulk(c3.Command("GET", "from")));
    }
}

