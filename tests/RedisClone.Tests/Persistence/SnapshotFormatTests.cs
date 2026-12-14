using System.Text;
using RedisClone.Persistence;
using RedisClone.Server;
using RedisClone.Storage;
using RedisClone.Tests.Support;
using static RedisClone.Tests.Support.RespAssert;

namespace RedisClone.Tests.Persistence;

public class SnapshotFormatTests
{
    private static void Populate(CommandHarness h)
    {
        h.Exec("SET", "str", "hello");
        h.Exec("SET", "int", "-12345");
        h.Exec("SET", "big", new string('x', 100_000));
        h.Exec("SET", "empty", "");
        h.Exec("SET", "ttl", "v", "PX", "60000");
        h.Exec("RPUSH", "list", "a", "b", "", "c");
        h.Exec("HSET", "hash", "f1", "v1", "f2", "");
        h.Exec("SADD", "set", "x", "y", "z");
        h.Exec("ZADD", "zset", "-inf", "low", "1.5", "mid", "+inf", "high", "0", "zero");
        h.Exec("SELECT", "3");
        h.Exec("SET", "db3", "three");
        h.Exec("SELECT", "0");
    }

    private static byte[] Save(CommandHarness h)
    {
        var cap = SnapshotCapture.Take(h.State.Executor.Shards, h.State.Config.Databases, h.Time.NowMs);
        using var ms = new MemoryStream();
        SnapshotWriter.Write(ms, cap, "test");
        return ms.ToArray();
    }

    private static SnapshotReader.LoadResult Load(CommandHarness target, byte[] data) =>
        SnapshotReader.Load(new MemoryStream(data), (db, _) => target.Shard.Databases[db], target.Time.NowMs);

    [Fact]
    public void Roundtrip_preserves_every_type_encoding_and_ttl()
    {
        var src = new CommandHarness();
        Populate(src);
        var data = Save(src);

        var dst = new CommandHarness();
        dst.Time.Advance(TimeSpan.Zero);
        var result = Load(dst, data);
        Assert.Equal(10, result.Keys);
        Assert.Equal("test", result.Aux["redis-ver"]);

        foreach (var h in new[] { src, dst })
        {
            Assert.Equal("hello", Bulk(h.Exec("GET", "str")));
            Assert.Equal("int", Bulk(h.Exec("OBJECT", "ENCODING", "int")));
            Assert.Equal(-12344, Int(h.Exec("INCR", "int")));
            Assert.Equal(100_000, Int(h.Exec("STRLEN", "big")));
            Assert.Equal("", Bulk(h.Exec("GET", "empty")));
            Assert.Equal(60000, Int(h.Exec("PTTL", "ttl")));
            Assert.Equal(["a", "b", "", "c"], Array(h.Exec("LRANGE", "list", "0", "-1")));
            Assert.Equal("", Bulk(h.Exec("HGET", "hash", "f2")));
            Assert.Equal(3, Int(h.Exec("SCARD", "set")));
            Assert.Equal(["low", "-inf", "zero", "0", "mid", "1.5", "high", "inf"], Array(h.Exec("ZRANGE", "zset", "0", "-1", "WITHSCORES")));
            Assert.Equal(1, Int(h.Exec("ZRANK", "zset", "zero")));
            h.Exec("SELECT", "3");
            Assert.Equal("three", Bulk(h.Exec("GET", "db3")));
            h.Exec("SELECT", "0");
        }
    }

    [Fact]
    public void Expired_keys_are_neither_saved_nor_loaded()
    {
        var src = new CommandHarness();
        src.Exec("SET", "a", "1", "PX", "100");
        src.Exec("SET", "b", "1", "PX", "10000");
        src.Time.Advance(TimeSpan.FromMilliseconds(200));
        var data = Save(src); // "a" is expired but not yet deleted: must not be written

        var dst = new CommandHarness();
        dst.Time.Advance(TimeSpan.FromSeconds(5)); // ...and "b" expires while the server is down
        var r = Load(dst, data);
        Assert.Equal(1, r.Keys);
        Assert.Equal(0, r.ExpiredSkipped);
        Assert.Equal(1, dst.Shard.Databases[0].Count);

        var dst2 = new CommandHarness();
        dst2.Time.Advance(TimeSpan.FromSeconds(30));
        Assert.Equal(1, Load(dst2, data).ExpiredSkipped);
        Assert.Equal(0, dst2.Shard.Databases[0].Count);
    }

    [Fact]
    public void Corruption_is_detected_by_checksum()
    {
        var src = new CommandHarness();
        Populate(src);
        var data = Save(src);
        int victim = System.Array.IndexOf(data, (byte)'h', 20); // somewhere in the payload ("hello", "hash"...)
        data[victim] ^= 0x20;
        Assert.Throws<SnapshotFormatException>(() => Load(new CommandHarness(), data));
    }

    [Fact]
    public void Truncation_and_bad_magic_are_rejected()
    {
        var src = new CommandHarness();
        Populate(src);
        var data = Save(src);
        foreach (int cut in new[] { 3, 10, data.Length / 2, data.Length - 1 })
        {
            Assert.Throws<SnapshotFormatException>(() => Load(new CommandHarness(), data[..cut]));
        }

        Assert.Throws<SnapshotFormatException>(() => Load(new CommandHarness(), Encoding.ASCII.GetBytes("REDIS0011")));
    }

    [Fact]
    public void Capture_is_isolated_from_later_writes()
    {
        var h = new CommandHarness();
        h.Exec("RPUSH", "l", "a");
        h.Exec("HSET", "h", "f", "1");
        h.Exec("ZADD", "z", "1", "m");
        h.Exec("SET", "n", "5");
        var cap = SnapshotCapture.Take(h.State.Executor.Shards, 16, h.Time.NowMs);
        h.Exec("RPUSH", "l", "b");
        h.Exec("HSET", "h", "f", "2");
        h.Exec("ZINCRBY", "z", "10", "m");
        h.Exec("INCR", "n");
        h.Exec("APPEND", "n", "x");

        using var ms = new MemoryStream();
        SnapshotWriter.Write(ms, cap, "t");
        var dst = new CommandHarness();
        Load(dst, ms.ToArray());
        Assert.Equal(["a"], Array(dst.Exec("LRANGE", "l", "0", "-1")));
        Assert.Equal("1", Bulk(dst.Exec("HGET", "h", "f")));
        Assert.Equal("1", Bulk(dst.Exec("ZSCORE", "z", "m")));
        Assert.Equal("5", Bulk(dst.Exec("GET", "n")));
    }

    [Fact]
    public void Large_dataset_roundtrip()
    {
        var h = new CommandHarness();
        var db = h.Shard.Databases[0];
        for (int i = 0; i < 50_000; i++) db.Add(Encoding.ASCII.GetBytes($"k{i}"), new RedisString(i));
        var data = Save(h);
        var dst = new CommandHarness();
        Assert.Equal(50_000, Load(dst, data).Keys);
        Assert.Equal("49999", Bulk(dst.Exec("GET", "k49999")));
    }
}

public class AofFormatTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("rc-aof-").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    private static string Resp(params string[][] cmds) => string.Concat(cmds.Select(c => Encoding.UTF8.GetString(CommandHarness.Encode(c))));

    private (CommandHarness H, AofLoader.Result R) Replay(string content, bool allowTruncated)
    {
        var path = Path.Combine(_dir, "test.aof");
        File.WriteAllText(path, content);
        var h = new CommandHarness();
        var client = new ClientSession("loader") { Authenticated = true, IsPrimaryLink = true };
        var r = AofLoader.Replay(path, client, (c, args) => h.Shard.Execute(c, args, h.Time.NowMs), allowTruncated);
        return (h, r);
    }

    [Fact]
    public void Replays_commands_with_select_and_transactions()
    {
        var aof = Resp(["SELECT", "0"], ["SET", "a", "1"], ["MULTI"], ["INCR", "a"], ["RPUSH", "l", "x"], ["EXEC"], ["SELECT", "2"], ["SET", "b", "2"]);
        var (h, r) = Replay(aof, allowTruncated: false);
        Assert.False(r.Truncated);
        Assert.Equal(8, r.Commands);
        Assert.Equal("2", Bulk(h.Exec("GET", "a")));
        h.Exec("SELECT", "2");
        Assert.Equal("2", Bulk(h.Exec("GET", "b")));
    }

    [Fact]
    public void Truncated_tail_is_cut_when_allowed()
    {
        var good = Resp(["SET", "a", "1"], ["SET", "b", "2"]);
        var content = good + "*3\r\n$3\r\nSET\r\n$1\r\nc\r\n$5\r\nhal"; // crash mid-write
        Assert.Throws<AofFormatException>(() => Replay(content, allowTruncated: false));
        var (h, r) = Replay(content, allowTruncated: true);
        Assert.True(r.Truncated);
        Assert.Equal(Encoding.UTF8.GetByteCount(good), r.ValidBytes);
        Assert.Equal("2", Bulk(h.Exec("GET", "b")));
        Assert.Equal(0, Int(h.Exec("EXISTS", "c")));
    }

    [Fact]
    public void Incomplete_transaction_is_discarded_as_a_unit()
    {
        var before = Resp(["SET", "a", "1"]);
        var content = before + Resp(["MULTI"], ["SET", "a", "2"], ["SET", "b", "2"]); // EXEC never written
        var (h, r) = Replay(content, allowTruncated: true);
        Assert.True(r.Truncated);
        Assert.Equal(Encoding.UTF8.GetByteCount(before), r.ValidBytes);
        Assert.Equal("1", Bulk(h.Exec("GET", "a")));
        Assert.Equal(0, Int(h.Exec("EXISTS", "b")));
        Assert.Equal("ERR EXEC without MULTI", Error(h.Exec(h.NewClient(), "EXEC")));
    }

    [Fact]
    public void Garbage_is_a_hard_error()
    {
        Assert.Throws<AofFormatException>(() => Replay(Resp(["SET", "a", "1"]) + "*2\r\n$x\r\n", allowTruncated: true));
    }

    [Fact]
    public void Manifest_roundtrip_and_validation()
    {
        var m = new AofManifest { Base = new("a.aof.2.base.rcdb", 2, 'b') };
        m.Incrs.Add(new("a.aof.3.incr.aof", 3, 'i'));
        m.Incrs.Add(new("a.aof.4.incr.aof", 4, 'i'));
        var parsed = AofManifest.Parse(m.ToString());
        Assert.Equal(m.ToString(), parsed.ToString());
        Assert.Equal(4, parsed.LastIncrSeq);
        Assert.Throws<FormatException>(() => AofManifest.Parse("file ../../etc/passwd seq 1 type b\n"));
        Assert.Throws<FormatException>(() => AofManifest.Parse("file a seq 2 type i\nfile b seq 1 type i\n"));
        Assert.Throws<FormatException>(() => AofManifest.Parse("file a seq 1 type b\nfile b seq 2 type b\n"));
    }

    [Fact]
    public void Writer_emits_select_and_resp()
    {
        var path = Path.Combine(_dir, "w.aof");
        using (var w = new AofWriter(path, () => AppendFsync.Always))
        {
            w.Propagate(0, [Encoding.ASCII.GetBytes("SET"), Encoding.ASCII.GetBytes("k"), Encoding.ASCII.GetBytes("v")]);
            w.Propagate(0, [Encoding.ASCII.GetBytes("DEL"), Encoding.ASCII.GetBytes("k")]);
            w.Propagate(5, [Encoding.ASCII.GetBytes("INCR"), Encoding.ASCII.GetBytes("n")]);
            Assert.Equal(0, w.Size); // nothing written until the batch ends
            w.FlushBatch();
            Assert.Equal(1, w.FsyncCount);
        }

        Assert.Equal(
            Resp(["SELECT", "0"], ["SET", "k", "v"], ["DEL", "k"], ["SELECT", "5"], ["INCR", "n"]),
            File.ReadAllText(path));
    }
}
