using RedisClone.Tests.Support;
using static RedisClone.Tests.Support.RespAssert;

namespace RedisClone.Tests.Commands;

public class KeyCommandTests
{
    private readonly CommandHarness h = new();

    [Fact]
    public void Del_and_exists_count_correctly()
    {
        h.Exec("MSET", "a", "1", "b", "2");
        Assert.Equal(3, Int(h.Exec("EXISTS", "a", "a", "b")));
        Assert.Equal(2, Int(h.Exec("DEL", "a", "b", "c")));
        Assert.Equal(0, Int(h.Exec("UNLINK", "a")));
    }

    [Fact]
    public void Expire_ttl_persist()
    {
        Assert.Equal(-2, Int(h.Exec("TTL", "k")));
        Assert.Equal(0, Int(h.Exec("EXPIRE", "k", "10")));
        h.Exec("SET", "k", "v");
        Assert.Equal(-1, Int(h.Exec("TTL", "k")));
        Assert.Equal(1, Int(h.Exec("EXPIRE", "k", "10")));
        Assert.Equal(10, Int(h.Exec("TTL", "k")));
        h.Time.Advance(TimeSpan.FromMilliseconds(4600));
        Assert.Equal(5, Int(h.Exec("TTL", "k"))); // 5.4s rounds to 5
        Assert.Equal(5400, Int(h.Exec("PTTL", "k")));
        Assert.Equal(1, Int(h.Exec("PERSIST", "k")));
        Assert.Equal(0, Int(h.Exec("PERSIST", "k")));
        Assert.Equal(-1, Int(h.Exec("EXPIRETIME", "k")));
        Assert.Equal(1, Int(h.Exec("PEXPIRE", "k", "100")));
        Assert.Equal(h.Time.NowMs + 100, Int(h.Exec("PEXPIRETIME", "k")));
        Assert.Equal(1, Int(h.Exec("EXPIREAT", "k", "1"))); // past: deleted
        Assert.Equal(0, Int(h.Exec("EXISTS", "k")));
    }

    [Fact]
    public void Expire_nx_xx_gt_lt()
    {
        h.Exec("SET", "k", "v");
        Assert.Equal(0, Int(h.Exec("EXPIRE", "k", "100", "XX")));
        Assert.Equal(0, Int(h.Exec("EXPIRE", "k", "100", "GT"))); // no TTL = infinite
        Assert.Equal(1, Int(h.Exec("EXPIRE", "k", "100", "NX")));
        Assert.Equal(0, Int(h.Exec("EXPIRE", "k", "200", "NX")));
        Assert.Equal(1, Int(h.Exec("EXPIRE", "k", "200", "GT")));
        Assert.Equal(0, Int(h.Exec("EXPIRE", "k", "50", "GT")));
        Assert.Equal(1, Int(h.Exec("EXPIRE", "k", "50", "LT")));
        Assert.Equal(0, Int(h.Exec("EXPIRE", "k", "60", "LT")));
        Assert.Contains("not compatible", Error(h.Exec("EXPIRE", "k", "1", "NX", "XX")));
        Assert.Contains("not compatible", Error(h.Exec("EXPIRE", "k", "1", "GT", "LT")));
        Assert.Contains("invalid expire", Error(h.Exec("EXPIRE", "k", "9223372036854775807")));
    }

    [Fact]
    public void Type_keys_scan_randomkey()
    {
        Assert.Equal("none", Simple(h.Exec("TYPE", "x")));
        h.Exec("MSET", "user:1", "a", "user:2", "b", "other", "c");
        Assert.Equal("string", Simple(h.Exec("TYPE", "other")));
        Assert.Equal(["user:1", "user:2"], Array(h.Exec("KEYS", "user:*")).Order());
        Assert.Equal(3, Array(h.Exec("KEYS", "*")).Length);

        var all = new HashSet<string>();
        string cursor = "0";
        do
        {
            var r = h.Exec("SCAN", cursor, "COUNT", "1");
            cursor = Bulk(r.Items![0])!;
            foreach (var k in Array(r.Items[1])) all.Add(k!);
        }
        while (cursor != "0");
        Assert.Equal(3, all.Count);

        var matched = Array(h.Exec("SCAN", "0", "MATCH", "user:*", "COUNT", "1000").Items![1]);
        Assert.Equal(2, matched.Length);
        Assert.Empty(Array(h.Exec("SCAN", "0", "TYPE", "list", "COUNT", "1000").Items![1]));
        Assert.Contains("invalid cursor", Error(h.Exec("SCAN", "abc")));
        Assert.NotNull(Bulk(h.Exec("RANDOMKEY")));
        h.Exec("FLUSHDB");
        Nil(h.Exec("RANDOMKEY"));
    }

    [Fact]
    public void Rename_moves_value_and_ttl()
    {
        Assert.Equal("ERR no such key", Error(h.Exec("RENAME", "a", "b")));
        h.Exec("SET", "a", "1", "EX", "100");
        h.Exec("SET", "b", "old");
        Ok(h.Exec("RENAME", "a", "b"));
        Assert.Equal("1", Bulk(h.Exec("GET", "b")));
        Assert.Equal(100, Int(h.Exec("TTL", "b")));
        Assert.Equal(0, Int(h.Exec("EXISTS", "a")));
        h.Exec("SET", "c", "x");
        Assert.Equal(0, Int(h.Exec("RENAMENX", "b", "c")));
        Assert.Equal(1, Int(h.Exec("RENAMENX", "b", "d")));
    }

    [Fact]
    public void Active_expiry_runs_from_cron()
    {
        for (int i = 0; i < 1000; i++) h.Exec("SET", $"k{i}", "v", "PX", "10");
        h.Time.Advance(TimeSpan.FromSeconds(1));
        for (int i = 0; i < 100 && h.Shard.Databases[0].Count > 0; i++) h.Cron();
        Assert.Equal(0, h.Shard.Databases[0].Count);
        Assert.Equal(0, Int(h.Exec("DBSIZE")));
    }
}

public class ServerCommandTests
{
    private readonly CommandHarness h = new();

    [Fact]
    public void Ping_echo()
    {
        Assert.Equal("PONG", Simple(h.Exec("PING")));
        Assert.Equal("hi", Bulk(h.Exec("PING", "hi")));
        Assert.Equal("hey", Bulk(h.Exec("ECHO", "hey")));
    }

    [Fact]
    public void Unknown_command_and_arity_errors_match_redis()
    {
        Assert.Equal("ERR unknown command 'FOO', with args beginning with: 'a' 'b' ", Error(h.Exec("FOO", "a", "b")));
        Assert.Equal("ERR wrong number of arguments for 'get' command", Error(h.Exec("GET")));
    }

    [Fact]
    public void Hello_switches_to_resp3()
    {
        var r = h.Exec("HELLO", "3");
        Assert.Equal(RedisClone.Protocol.RespPrefix.Map, r.Type);
        Nil(h.Exec("GET", "missing"));
        Assert.Equal(RedisClone.Protocol.RespPrefix.Null, h.Exec("GET", "missing").Type);
        Assert.Contains("NOPROTO", Error(h.Exec("HELLO", "4")));
        h.Exec("HELLO", "2");
        Assert.Equal(RedisClone.Protocol.RespPrefix.BulkString, h.Exec("GET", "missing").Type);
    }

    [Fact]
    public void Select_isolates_databases()
    {
        h.Exec("SET", "k", "db0");
        Ok(h.Exec("SELECT", "1"));
        Nil(h.Exec("GET", "k"));
        h.Exec("SET", "k", "db1");
        Ok(h.Exec("SELECT", "0"));
        Assert.Equal("db0", Bulk(h.Exec("GET", "k")));
        Assert.Contains("out of range", Error(h.Exec("SELECT", "16")));
        h.Exec("FLUSHALL");
        Assert.Equal(0, Int(h.Exec("DBSIZE")));
    }

    [Fact]
    public void Config_get_set()
    {
        Assert.Equal(["hz", "10"], Array(h.Exec("CONFIG", "GET", "hz")));
        Ok(h.Exec("CONFIG", "SET", "hz", "20"));
        Assert.Equal(["hz", "20"], Array(h.Exec("CONFIG", "GET", "HZ")));
        Assert.Contains("immutable", Error(h.Exec("CONFIG", "SET", "port", "1")));
        Assert.Contains("Unknown option", Error(h.Exec("CONFIG", "SET", "nope", "1")));
        Assert.True(Array(h.Exec("CONFIG", "GET", "append*")).Length >= 6);
    }

    [Fact]
    public void Info_contains_sections()
    {
        h.Exec("SET", "k", "v");
        var info = Bulk(h.Exec("INFO"))!;
        Assert.Contains("redis_version:", info);
        Assert.Contains("db0:keys=1,expires=0", info);
        Assert.Contains("# Memory", info);
        var only = Bulk(h.Exec("INFO", "keyspace"))!;
        Assert.DoesNotContain("# Server", only);
    }

    [Fact]
    public void Client_commands()
    {
        Ok(h.Exec("CLIENT", "SETNAME", "me"));
        Assert.Equal("me", Bulk(h.Exec("CLIENT", "GETNAME")));
        Assert.Equal(h.Client.Id, Int(h.Exec("CLIENT", "ID")));
        Assert.Contains("name=me", Bulk(h.Exec("CLIENT", "LIST")));
        Ok(h.Exec("CLIENT", "SETINFO", "LIB-NAME", "x"));
    }

    [Fact]
    public void Auth_required_when_requirepass_set()
    {
        var hh = new CommandHarness(new RedisClone.Server.ServerConfig { RequirePass = "s3cret" });
        var c = hh.NewClient();
        Assert.StartsWith("NOAUTH", Error(hh.Exec(c, "GET", "k")));
        Assert.StartsWith("WRONGPASS", Error(hh.Exec(c, "AUTH", "nope")));
        Ok(hh.Exec(c, "AUTH", "s3cret"));
        Nil(hh.Exec(c, "GET", "k"));
    }

    [Fact]
    public void Quit_requests_close()
    {
        Ok(h.Exec("QUIT"));
        Assert.True(h.Client.CloseRequested);
    }

    [Fact]
    public void Command_count_and_getkeys()
    {
        Assert.True(Int(h.Exec("COMMAND", "COUNT")) > 40);
        Assert.Equal(["a", "c"], Array(h.Exec("COMMAND", "GETKEYS", "MSET", "a", "b", "c", "d")));
    }
}
