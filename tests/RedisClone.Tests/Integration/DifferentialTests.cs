using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using RedisClone.Protocol;
using RedisClone.Tests.Support;

namespace RedisClone.Tests.Integration;

/// <summary>
/// Differential testing: the same command script runs against the real redis-server and our server,
/// and the raw replies must match exactly. Skipped where redis-server is not installed.
/// Scripts avoid features whose output changed between Redis 7.0 (the distro binary) and 7.2 (the
/// version we emulate): ZRANK WITHSCORE, and %.17g vs shortest round-trip double formatting.
/// </summary>
public sealed class RealRedisFixture : IAsyncLifetime
{
    private Process? _process;

    public int Port { get; private set; }

    public bool Available { get; private set; }

    public async ValueTask InitializeAsync()
    {
        var path = new[] { "/usr/bin/redis-server", "/usr/local/bin/redis-server" }.FirstOrDefault(File.Exists);
        if (path is null) return;
        var l = new TcpListener(IPAddress.Loopback, 0);
        l.Start();
        Port = ((IPEndPoint)l.LocalEndpoint).Port;
        l.Stop();
        _process = Process.Start(new ProcessStartInfo(path, ["--port", Port.ToString(), "--save", "", "--appendonly", "no", "--bind", "127.0.0.1"]) { RedirectStandardOutput = true });
        for (int i = 0; i < 50; i++)
        {
            try
            {
                using var c = new RawClient(Port);
                c.Command("PING");
                Available = true;
                return;
            }
            catch (SocketException)
            {
                await Task.Delay(100);
            }
        }
    }

    public ValueTask DisposeAsync()
    {
        try { _process?.Kill(); } catch (InvalidOperationException) { }
        _process?.Dispose();
        return ValueTask.CompletedTask;
    }
}

public class DifferentialTests(ServerFixture ours, RealRedisFixture real) : IClassFixture<ServerFixture>, IClassFixture<RealRedisFixture>
{
    public static TheoryData<string> Scripts => new()
    {
        "strings",
        "lists",
        "hashes",
        "sets",
        "zsets",
        "errors",
        "transactions",
        "pubsub",
        "blocking",
        "streams",
        "stream-groups",
    };

    private static readonly Dictionary<string, string[][]> Script = new()
    {
        ["strings"] =
        [
            ["SET", "d:s", "hello"], ["GET", "d:s"], ["APPEND", "d:s", " world"], ["GETRANGE", "d:s", "-5", "-1"],
            ["SETRANGE", "d:s", "20", "x"], ["STRLEN", "d:s"], ["SET", "d:n", "10"], ["INCRBY", "d:n", "-20"],
            ["INCRBYFLOAT", "d:n", "0.25"], ["SET", "d:n", "5", "NX"], ["SET", "d:n", "5", "XX", "GET"],
            ["MSETNX", "d:a", "1", "d:n", "2"], ["MGET", "d:a", "d:n", "d:missing"], ["GETDEL", "d:n"], ["EXISTS", "d:n", "d:s", "d:s"],
            ["OBJECT", "ENCODING", "d:s"], ["SET", "d:i", "-12345"], ["OBJECT", "ENCODING", "d:i"], ["SET", "d:i", "007"],
            ["OBJECT", "ENCODING", "d:i"], ["MSET", "d:i", "99"], ["OBJECT", "ENCODING", "d:i"], ["SET", "d:i", "12345678901234567890"],
            ["OBJECT", "ENCODING", "d:i"], ["DEL", "d:s", "d:a", "d:i"],
        ],
        ["lists"] =
        [
            ["RPUSH", "d:l", "a", "b", "c", "b", "a"], ["LRANGE", "d:l", "-100", "100"], ["LRANGE", "d:l", "3", "1"],
            ["LPOS", "d:l", "b", "RANK", "2"], ["LPOS", "d:l", "a", "COUNT", "0", "MAXLEN", "3"], ["LINSERT", "d:l", "AFTER", "c", "X"],
            ["LREM", "d:l", "-1", "a"], ["LTRIM", "d:l", "1", "-2"], ["LRANGE", "d:l", "0", "-1"], ["LPOP", "d:l", "0"],
            ["RPOP", "d:l", "10"], ["EXISTS", "d:l"], ["LPOP", "d:l"],
        ],
        ["hashes"] =
        [
            ["HSET", "d:h", "a", "1", "b", "x"], ["HINCRBY", "d:h", "a", "41"], ["HINCRBY", "d:h", "b", "1"],
            ["HINCRBYFLOAT", "d:h", "a", "0.5"], ["HMGET", "d:h", "a", "nope"], ["HSTRLEN", "d:h", "a"], ["HDEL", "d:h", "a", "b"], ["EXISTS", "d:h"],
        ],
        ["sets"] =
        [
            ["SADD", "d:s1", "a", "b", "c"], ["SADD", "d:s2", "c", "d"], ["SINTERCARD", "2", "d:s1", "d:s2"],
            ["SMISMEMBER", "d:s1", "a", "d"], ["SMOVE", "d:s1", "d:s2", "a"], ["SCARD", "d:s2"], ["SDIFFSTORE", "d:s3", "d:s1", "d:s2"],
            ["SCARD", "d:s3"], ["DEL", "d:s1", "d:s2", "d:s3"],
        ],
        ["zsets"] =
        [
            ["ZADD", "d:z", "1", "a", "2", "b", "2", "c", "3", "d", "-inf", "m", "+inf", "M"], ["ZRANGE", "d:z", "0", "-1", "WITHSCORES"],
            ["ZRANGE", "d:z", "(1", "3", "BYSCORE", "LIMIT", "1", "2", "WITHSCORES"], ["ZRANGE", "d:z", "+inf", "2", "BYSCORE", "REV"],
            ["ZRANGEBYLEX", "d:z", "[b", "(d"], ["ZCOUNT", "d:z", "-inf", "(2"], ["ZRANK", "d:z", "c"], ["ZREVRANK", "d:z", "c"],
            ["ZADD", "d:z", "GT", "CH", "1", "d", "5", "a"], ["ZINCRBY", "d:z", "0.5", "b"], ["ZSCORE", "d:z", "b"], ["ZMSCORE", "d:z", "a", "zz"],
            ["ZPOPMIN", "d:z", "2"], ["ZREMRANGEBYSCORE", "d:z", "(2", "+inf"], ["ZRANGE", "d:z", "0", "-1", "WITHSCORES"], ["DEL", "d:z"],
        ],
        ["errors"] =
        [
            ["GET"], ["SET", "d:e", "v", "EX", "0"], ["SET", "d:e", "v", "EX", "1", "PX", "1"], ["INCR", "d:nope", "x"],
            ["SET", "d:e", "abc"], ["INCR", "d:e"], ["LPUSH", "d:e", "x"], ["ZADD", "d:z2", "NX", "XX", "1", "a"],
            ["EXPIRE", "d:e", "10", "NX", "XX"], ["HSET", "d:h2", "a"], ["SELECT", "99"], ["DEL", "d:e"],
        ],
        ["transactions"] =
        [
            ["EXEC"], ["DISCARD"], ["MULTI"], ["MULTI"], ["WATCH", "d:t"], ["SET", "d:t", "a"], ["LPUSH", "d:t", "x"], ["INCR", "d:t"],
            ["EXEC"], ["GET", "d:t"], ["MULTI"], ["SET", "d:t", "b"], ["NOSUCHCMD"], ["EXEC"], ["GET", "d:t"],
            ["WATCH", "d:t", "d:t2"], ["UNWATCH"], ["MULTI"], ["DISCARD"], ["DEL", "d:t"],
        ],
        ["blocking"] =
        [
            // Only paths that answer at once (data present, short timeouts, MULTI, argument errors).
            ["RPUSH", "d:bl", "a", "b", "c"], ["BLPOP", "d:none", "d:bl", "0"], ["BRPOP", "d:bl", "1"], ["BLPOP", "d:none", "0.01"],
            ["BLMOVE", "d:bl", "d:bd", "LEFT", "RIGHT", "0"], ["BLMOVE", "d:none", "d:bd", "LEFT", "RIGHT", "0.01"],
            ["RPUSH", "d:bl", "x", "y"], ["BRPOPLPUSH", "d:bl", "d:bd", "0"], ["LRANGE", "d:bd", "0", "-1"],
            ["LMPOP", "2", "d:none", "d:bd", "LEFT"], ["LMPOP", "1", "d:bd", "RIGHT", "COUNT", "10"], ["LMPOP", "1", "d:bd", "LEFT"],
            ["BLMPOP", "0.01", "1", "d:bd", "LEFT"], ["BLMPOP", "0", "1", "d:bl", "RIGHT", "COUNT", "5"],
            ["ZADD", "d:bz", "1", "a", "2", "b", "3", "c", "4", "d"], ["BZPOPMIN", "d:none", "d:bz", "0"], ["BZPOPMAX", "d:bz", "0"],
            ["ZMPOP", "1", "d:bz", "MIN"], ["ZMPOP", "1", "d:bz", "MAX", "COUNT", "9"], ["BZMPOP", "0.01", "1", "d:bz", "MIN"],
            ["BZPOPMIN", "d:bz", "0.01"],
            ["MULTI"], ["BLPOP", "d:none", "0"], ["BZPOPMAX", "d:none", "0"], ["BLMOVE", "d:none", "d:bd", "LEFT", "LEFT", "0"],
            ["BLMPOP", "0", "1", "d:none", "LEFT"], ["EXEC"],
            ["SET", "d:bs", "str"], ["BLPOP", "d:bs", "0"], ["BZPOPMIN", "d:bs", "0"], ["BLMOVE", "d:bs", "d:bd", "LEFT", "LEFT", "0"],
            ["RPUSH", "d:bl", "v"], ["BLMOVE", "d:bl", "d:bs", "LEFT", "LEFT", "0"], ["LLEN", "d:bl"],
            ["BLPOP", "d:bl", "-1"], ["BLPOP", "d:bl", "abc"], ["BLPOP", "d:bl"], // "inf" is worded differently by 7.0 and 7.2+
            ["LMPOP", "0", "d:bl", "LEFT"], ["LMPOP", "1", "d:bl", "UP"], ["LMPOP", "1", "d:bl", "LEFT", "COUNT", "0"],
            ["LMPOP", "1", "d:bl", "LEFT", "COUNT", "1", "COUNT", "1"], ["LMPOP", "3", "d:bl", "LEFT"], ["BLMPOP", "0", "0", "d:bl", "LEFT"],
            ["ZMPOP", "1", "d:bz", "SIDEWAYS"], ["BZMPOP", "x", "1", "d:bz", "MIN"], ["BLMOVE", "d:bl", "d:bd", "UP", "LEFT", "0"],
            ["DEL", "d:bl", "d:bd", "d:bs"],
        ],
        ["streams"] =
        [
            ["DEL", "d:s", "d:t", "d:none", "d:nokey", "d:nokey2", "d:str"], ["XADD", "d:s", "1-1", "a", "1"], ["XADD", "d:s", "1-1", "a", "1"], ["XADD", "d:s", "0-0", "a", "1"],
            ["XADD", "d:s", "abc", "a", "1"], ["XADD", "d:s", "1-*", "b", "2"], ["XADD", "d:s", "5", "c", "3"],
            ["XADD", "d:s", "MAXLEN", "-1", "*", "a", "1"], ["XADD", "d:s", "LIMIT", "5", "*", "a", "1"],
            ["XADD", "d:s", "MAXLEN", "5", "LIMIT", "5", "*", "a", "1"], ["XADD", "d:s", "*", "a"],
            ["XADD", "d:none", "NOMKSTREAM", "*", "a", "1"], ["XADD", "d:s", "6-0", "d", "4", "e", "5"],
            ["XADD", "d:s", "MAXLEN", "=", "4", "7-0", "f", "6"], ["XLEN", "d:s"], ["XLEN", "d:none"],
            ["XRANGE", "d:s", "-", "+"], ["XRANGE", "d:s", "-", "+", "COUNT", "0"],
            ["XRANGE", "d:s", "-", "+", "COUNT", "2"], ["XRANGE", "d:s", "(1-2", "+"], ["XRANGE", "d:s", "-", "(6-0"],
            ["XRANGE", "d:s", "5", "6"], ["XRANGE", "d:s", "(-", "+"],
            ["XRANGE", "d:s", "(18446744073709551615-18446744073709551615", "+"], ["XRANGE", "d:s", "-", "(0-0"],
            ["XRANGE", "d:s", "-", "+", "COUNT"], ["XRANGE", "d:none", "-", "+"],
            ["XREVRANGE", "d:s", "+", "-", "COUNT", "2"], ["XREVRANGE", "d:s", "6", "5"],
            ["XREVRANGE", "d:s", "(7-0", "-"], ["XDEL", "d:s", "5-0", "99-0", "abc"], ["XDEL", "d:s", "5-0", "99-0"],
            ["XDEL", "d:none", "1-1"], ["XTRIM", "d:s", "MAXLEN", "1"], ["XTRIM", "d:s", "MAXLEN"],
            ["XTRIM", "d:s", "MINID", "=", "0", "LIMIT", "1"], ["XTRIM", "d:s", "FOO", "1"],
            ["XTRIM", "d:none", "MAXLEN", "0"], ["XRANGE", "d:s", "-", "+"],
            ["XADD", "d:t", "MINID", "=", "3", "1-0", "a", "1"], ["XADD", "d:t", "MINID", "=", "3", "5-0", "a", "1"],
            ["XRANGE", "d:t", "-", "+"], ["XSETID", "d:t", "4-0"], ["XSETID", "d:nokey", "9-9"],
            ["XSETID", "d:s", "99-0", "ENTRIESADDED", "0"], ["XSETID", "d:s", "99-0", "MAXDELETEDID", "100-0"],
            ["XSETID", "d:s", "99-0", "ENTRIESADDED", "50", "MAXDELETEDID", "98-0"], ["XADD", "d:s", "99-0", "x", "1"],
            ["XADD", "d:s", "99-*", "x", "1"], ["XREAD", "STREAMS", "d:s"], ["XREAD", "STREAMS", "d:s", ">"],
            ["XREAD", "COUNT", "-1", "STREAMS", "d:s", "0"], ["XREAD", "BLOCK", "-1", "STREAMS", "d:s", "0"],
            ["XREAD", "BLOCK", "abc", "STREAMS", "d:s", "0"], ["XREAD", "STREAMS", "d:s", "0", "extra"],
            ["XREAD", "COUNT", "1", "STREAMS", "d:s", "d:t", "0", "0"], ["XREAD", "STREAMS", "d:s", "$"],
            ["XREAD", "STREAMS", "d:none", "0"], ["XREAD", "GROUP", "g", "c", "STREAMS", "d:s", "0"],
            ["SET", "d:str", "x"], ["XADD", "d:str", "*", "a", "1"], ["XREAD", "STREAMS", "d:str", "0"],
            ["XRANGE", "d:str", "-", "+"],
        ],
        ["stream-groups"] =
        [
            // Idle times in XPENDING replies are masked (see Normalize); XINFO STREAM reports radix-tree
            // sizes that depend on the implementation, so only its error path is compared.
            ["DEL", "d:s", "d:t", "d:none", "d:nokey", "d:nokey2", "d:str"], ["XADD", "d:s", "1-1", "a", "1"], ["XADD", "d:s", "1-2", "b", "2"], ["XADD", "d:s", "5-0", "c", "3"],
            ["XGROUP", "CREATE", "d:s", "g", "0"], ["XGROUP", "CREATE", "d:s", "g", "0"],
            ["XGROUP", "CREATE", "d:nokey", "g", "0"], ["XGROUP", "CREATE", "d:nokey", "g", "$", "MKSTREAM"],
            ["XLEN", "d:nokey"], ["XGROUP", "SETID", "d:s", "nog", "0"],
            ["XREADGROUP", "GROUP", "nog", "c", "STREAMS", "d:s", ">"],
            ["XREADGROUP", "GROUP", "g", "c", "STREAMS", "d:s", "$"], ["XGROUP", "FOO"],
            ["XGROUP", "CREATE", "d:s", "g2", "0", "ENTRIESREAD", "-5"],
            ["XGROUP", "CREATE", "d:s", "g2", "$", "ENTRIESREAD", "3"], ["XGROUP", "CREATE", "d:s", "g3", "0", "BAD"],
            ["XPENDING", "d:s", "nog"], ["XPENDING", "d:s", "g"], ["XACK", "d:s", "g", "abc"],
            ["XCLAIM", "d:s", "g", "c", "0", "abc"], ["XAUTOCLAIM", "d:s", "g", "c", "0", "0", "COUNT", "0"],
            ["XINFO", "FOO"], ["XINFO", "STREAM", "d:nokey2"], ["XREADGROUP", "GROUP", "g", "c", "STREAMS", "d:s", "0"],
            ["XREADGROUP", "GROUP", "g", "c", "COUNT", "1", "STREAMS", "d:s", ">"],
            ["XREADGROUP", "GROUP", "g", "c", "STREAMS", "d:s", "0"],
            ["XREADGROUP", "GROUP", "g", "c", "STREAMS", "d:s", ">"],
            ["XREADGROUP", "GROUP", "g", "c", "STREAMS", "d:s", ">"], ["XPENDING", "d:s", "g"],
            ["XPENDING", "d:s", "g", "-", "+", "-5"], ["XPENDING", "d:s", "g", "-", "+", "0"],
            ["XPENDING", "d:s", "g", "-", "+"], ["XPENDING", "d:s", "g", "IDLE", "10", "-", "+", "1"],
            ["XDEL", "d:s", "1-1"], ["XREADGROUP", "GROUP", "g", "c", "STREAMS", "d:s", "0"],
            ["XREADGROUP", "GROUP", "g", "c", "COUNT", "1", "STREAMS", "d:s", "1-1"],
            ["XAUTOCLAIM", "d:s", "g", "c2", "0", "0", "COUNT", "1", "JUSTID"],
            ["XAUTOCLAIM", "d:s", "g", "c2", "0", "0"], ["XCLAIM", "d:s", "g", "c3", "0", "5-0", "JUSTID"],
            ["XCLAIM", "d:s", "g", "c3", "0", "1-1", "1-2", "FORCE"], ["XCLAIM", "d:s", "g", "c3", "0", "1-2", "FOO"],
            ["XPENDING", "d:s", "g"], ["XGROUP", "CREATECONSUMER", "d:s", "g", "c"],
            ["XGROUP", "CREATECONSUMER", "d:s", "g", "new"], ["XGROUP", "DELCONSUMER", "d:s", "g", "c3"],
            ["XGROUP", "DELCONSUMER", "d:s", "g", "nobody"], ["XGROUP", "DESTROY", "d:s", "g2"],
            ["XGROUP", "DESTROY", "d:s", "g2"], ["XACK", "d:s", "g", "1-2", "5-0"], ["XACK", "d:s", "nog", "1-2"],
            ["XACK", "d:none", "g", "1-2"], ["XINFO", "GROUPS", "d:s"],
            ["XGROUP", "SETID", "d:s", "g", "0", "ENTRIESREAD", "0"],
            ["XREADGROUP", "GROUP", "g", "c", "NOACK", "STREAMS", "d:s", ">"], ["XPENDING", "d:s", "g"],
            ["XINFO", "GROUPS", "d:s"], ["XGROUP", "SETID", "d:s", "g", "$"], ["XINFO", "GROUPS", "d:s"],
            ["XADD", "d:s", "6-0", "d", "4"], ["XINFO", "GROUPS", "d:s"], ["XDEL", "d:s", "6-0"],
            ["XINFO", "GROUPS", "d:s"], ["XADD", "d:s", "7-0", "e", "5"], ["XINFO", "GROUPS", "d:s"],
            ["XREADGROUP", "GROUP", "g", "c", "STREAMS", "d:s", ">"], ["XINFO", "GROUPS", "d:s"],
            ["XINFO", "STREAM", "d:nokey"], ["XREADGROUP", "GROUP", "g", "c", "STREAMS", "d:s"],
            ["XREADGROUP", "STREAMS", "d:s", ">"], ["XREADGROUP", "GROUP", "g", "c", "FOO", "STREAMS", "d:s", ">"],
            ["XGROUP", "CREATE", "d:s", "g4", "0"],
            ["XREADGROUP", "GROUP", "g4", "c", "COUNT", "2", "STREAMS", "d:s", ">"], ["XINFO", "GROUPS", "d:s"],
            ["XAUTOCLAIM", "d:s", "g4", "c2", "0", "(1-2"], ["XAUTOCLAIM", "d:s", "g4", "c2", "0", "-", "COUNT", "1"],
            ["XAUTOCLAIM", "d:s", "g4", "c2", "0", "-", "FOO"], ["XAUTOCLAIM", "d:s", "g4", "c2", "x", "-"],
            ["XCLAIM", "d:s", "g4", "c", "x", "1-2"], ["XCLAIM", "d:s", "g4", "c", "0", "1-2", "IDLE", "x"],
            ["XCLAIM", "d:s", "g4", "c", "0", "1-2", "RETRYCOUNT", "7", "JUSTID"],
            ["XPENDING", "d:s", "g4", "-", "+", "10", "c"],
        ],
        ["pubsub"] =
        [
            ["PUBLISH", "d:none", "x"], ["PUBSUB", "NUMSUB", "d:none"], ["PUBSUB", "CHANNELS", "d:none*"], ["UNSUBSCRIBE"],
            ["PUNSUBSCRIBE"], ["PUBSUB", "NOPE"],
        ],
    };

    /// <summary>Masks values that depend on timing: the idle column of extended XPENDING replies.</summary>
    private static string Normalize(string[] cmd, RespValue v)
    {
        if (cmd[0] == "XPENDING" && cmd.Length > 3 && v.Items is { } rows)
        {
            return "[" + string.Join(", ", rows.Select(r => r.Items is { Length: 4 } f ? $"[{f[0]}, {f[1]}, idle, {f[3]}]" : r.ToString())) + "]";
        }

        return v.ToString();
    }

    /// <summary>Lets the sharded variant co-locate the script's keys with a hash tag.</summary>
    protected virtual string[] Adapt(string[] cmd) => cmd;

    [Theory]
    [MemberData(nameof(Scripts))]
    public void Replies_match_real_redis(string name)
    {
        Assert.SkipUnless(real.Available, "redis-server not installed");
        using var a = new RawClient(ours.Port);
        using var b = new RawClient(real.Port);
        // Collect every mismatch, not just the first: one CI run against a newer Redis shows them all.
        var mismatches = new List<string>();
        foreach (var original in Script[name])
        {
            var cmd = Adapt(original);
            var expected = Normalize(cmd, b.Command(cmd));
            var actual = Normalize(cmd, a.Command(cmd));
            if (expected != actual) mismatches.Add($"{string.Join(' ', cmd)}\n  redis: {expected}\n  ours:  {actual}");
        }

        Assert.True(mismatches.Count == 0, string.Join("\n", mismatches));
    }
}
