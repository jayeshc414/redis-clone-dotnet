using RedisClone.Tests.Support;
using static RedisClone.Tests.Support.RespAssert;

namespace RedisClone.Tests.Commands;

public class ListCommandTests
{
    private readonly CommandHarness h = new();

    [Fact]
    public void Push_pop_range()
    {
        Assert.Equal(3, Int(h.Exec("RPUSH", "l", "a", "b", "c")));
        Assert.Equal(4, Int(h.Exec("LPUSH", "l", "z")));
        Assert.Equal(["z", "a", "b", "c"], Array(h.Exec("LRANGE", "l", "0", "-1")));
        Assert.Equal(["a", "b"], Array(h.Exec("LRANGE", "l", "1", "2")));
        Assert.Empty(Array(h.Exec("LRANGE", "l", "10", "20")));
        Assert.Equal("z", Bulk(h.Exec("LPOP", "l")));
        Assert.Equal("c", Bulk(h.Exec("RPOP", "l")));
        Assert.Equal(["a", "b"], Array(h.Exec("LPOP", "l", "5")));
        Assert.Equal(0, Int(h.Exec("EXISTS", "l"))); // empty list removes the key
        Nil(h.Exec("LPOP", "l"));
        Nil(h.Exec("LPOP", "l", "2"));
        Assert.Equal(0, Int(h.Exec("LPUSHX", "l", "x")));
        Assert.Equal("list", Simple(h.Exec("TYPE", "nope")) == "none" ? "list" : "?");
    }

    [Fact]
    public void Index_set_trim_rem_insert_pos()
    {
        h.Exec("RPUSH", "l", "a", "b", "a", "c", "a");
        Assert.Equal("c", Bulk(h.Exec("LINDEX", "l", "-2")));
        Nil(h.Exec("LINDEX", "l", "99"));
        Ok(h.Exec("LSET", "l", "1", "B"));
        Assert.Equal("ERR index out of range", Error(h.Exec("LSET", "l", "9", "x")));
        Assert.Equal("ERR no such key", Error(h.Exec("LSET", "nope", "0", "x")));
        Assert.Equal(2, Int(h.Exec("LPOS", "l", "a", "RANK", "-1")) == 4 ? 2 : -1);
        Assert.Equal(["0", "2", "4"], Array(h.Exec("LPOS", "l", "a", "COUNT", "0")));
        Assert.Equal(2, Int(h.Exec("LREM", "l", "2", "a")));
        Assert.Equal(["B", "c", "a"], Array(h.Exec("LRANGE", "l", "0", "-1")));
        Assert.Equal(4, Int(h.Exec("LINSERT", "l", "BEFORE", "c", "x")));
        Assert.Equal(-1, Int(h.Exec("LINSERT", "l", "AFTER", "nope", "x")));
        Ok(h.Exec("LTRIM", "l", "1", "2"));
        Assert.Equal(["x", "c"], Array(h.Exec("LRANGE", "l", "0", "-1")));
        Assert.Equal(2, Int(h.Exec("LLEN", "l")));
        h.Exec("RPUSH", "r", "1", "1", "1");
        Assert.Equal(2, Int(h.Exec("LREM", "r", "-2", "1")));
    }

    [Fact]
    public void Lmove_and_rpoplpush()
    {
        h.Exec("RPUSH", "src", "1", "2", "3");
        Assert.Equal("3", Bulk(h.Exec("RPOPLPUSH", "src", "dst")));
        Assert.Equal("1", Bulk(h.Exec("LMOVE", "src", "dst", "LEFT", "RIGHT")));
        Assert.Equal(["3", "1"], Array(h.Exec("LRANGE", "dst", "0", "-1")));
        Assert.Equal("2", Bulk(h.Exec("LMOVE", "src", "src2", "LEFT", "LEFT")));
        Assert.Equal(0, Int(h.Exec("EXISTS", "src")));
        h.Exec("SET", "str", "x");
        Assert.StartsWith("WRONGTYPE", Error(h.Exec("LMOVE", "dst", "str", "LEFT", "LEFT")));
        Assert.Equal(2, Int(h.Exec("LLEN", "dst"))); // nothing popped on error
    }

    [Fact]
    public void Wrongtype_everywhere()
    {
        h.Exec("SET", "s", "x");
        foreach (var cmd in new[] { new[] { "LPUSH", "s", "a" }, ["LRANGE", "s", "0", "1"], ["HSET", "s", "f", "v"], ["SADD", "s", "m"], ["ZADD", "s", "1", "m"], ["HGET", "s", "f"], ["ZSCORE", "s", "m"] })
        {
            Assert.StartsWith("WRONGTYPE", Error(h.Exec(cmd)));
        }

        h.Exec("RPUSH", "l", "a");
        Assert.StartsWith("WRONGTYPE", Error(h.Exec("GET", "l")));
        Assert.StartsWith("WRONGTYPE", Error(h.Exec("INCR", "l")));
    }
}

public class HashCommandTests
{
    private readonly CommandHarness h = new();

    [Fact]
    public void Hash_basics()
    {
        Assert.Equal(2, Int(h.Exec("HSET", "h", "a", "1", "b", "2")));
        Assert.Equal(0, Int(h.Exec("HSET", "h", "a", "10")));
        Assert.Equal("10", Bulk(h.Exec("HGET", "h", "a")));
        Nil(h.Exec("HGET", "h", "zz"));
        Assert.Equal(["10", null], Array(h.Exec("HMGET", "h", "a", "zz")));
        Assert.Equal(2, Int(h.Exec("HLEN", "h")));
        Assert.Equal(1, Int(h.Exec("HEXISTS", "h", "b")));
        Assert.Equal(2, Int(h.Exec("HSTRLEN", "h", "a")));
        Assert.Equal(["a", "10", "b", "2"], Array(h.Exec("HGETALL", "h")).Chunk(2).OrderBy(p => p[0]).SelectMany(p => p).ToArray());
        Assert.Equal(["a", "b"], Array(h.Exec("HKEYS", "h")).Order());
        Assert.Equal(0, Int(h.Exec("HSETNX", "h", "a", "x")));
        Assert.Equal(1, Int(h.Exec("HSETNX", "h", "c", "x")));
        Ok(h.Exec("HMSET", "h", "d", "4"));
        Assert.Equal(15, Int(h.Exec("HINCRBY", "h", "a", "5")));
        Assert.Equal("ERR hash value is not an integer", Error(h.Exec("HINCRBY", "h", "c", "1")));
        Assert.Equal("2.5", Bulk(h.Exec("HINCRBYFLOAT", "h", "b", "0.5")));
        Assert.Equal(2, Int(h.Exec("HDEL", "h", "a", "b", "nope")));
        Assert.Equal(2, Array(h.Exec("HSCAN", "h", "0").Items![1]).Length / 2);
        h.Exec("HDEL", "h", "c", "d");
        Assert.Equal(0, Int(h.Exec("EXISTS", "h")));
        Assert.Contains("wrong number", Error(h.Exec("HSET", "h", "a", "1", "b")));
    }

    [Fact]
    public void Hgetall_is_a_map_in_resp3()
    {
        h.Exec("HSET", "h", "a", "1");
        h.Exec("HELLO", "3");
        Assert.Equal(RedisClone.Protocol.RespPrefix.Map, h.Exec("HGETALL", "h").Type);
    }

    [Fact]
    public void Hrandfield()
    {
        h.Exec("HSET", "h", "a", "1", "b", "2", "c", "3");
        Assert.Contains(Bulk(h.Exec("HRANDFIELD", "h")), new[] { "a", "b", "c" });
        Assert.Equal(3, Array(h.Exec("HRANDFIELD", "h", "10")).Distinct().Count());
        Assert.Equal(10, Array(h.Exec("HRANDFIELD", "h", "-10")).Length);
        Assert.Equal(4, Array(h.Exec("HRANDFIELD", "h", "2", "WITHVALUES")).Length);
    }
}

public class SetCommandTests
{
    private readonly CommandHarness h = new();

    [Fact]
    public void Set_basics()
    {
        Assert.Equal(3, Int(h.Exec("SADD", "s", "a", "b", "c", "a")));
        Assert.Equal(0, Int(h.Exec("SADD", "s", "a")));
        Assert.Equal(3, Int(h.Exec("SCARD", "s")));
        Assert.Equal(1, Int(h.Exec("SISMEMBER", "s", "a")));
        Assert.Equal(["1", "0"], Array(h.Exec("SMISMEMBER", "s", "a", "z")));
        Assert.Equal(["a", "b", "c"], Array(h.Exec("SMEMBERS", "s")).Order());
        Assert.Equal(1, Int(h.Exec("SREM", "s", "a", "z")));
        Assert.Equal(1, Int(h.Exec("SMOVE", "s", "t", "b")));
        Assert.Equal(0, Int(h.Exec("SMOVE", "s", "t", "nope")));
        Assert.Equal(["c"], Array(h.Exec("SMEMBERS", "s")));
        Assert.Equal("c", Bulk(h.Exec("SPOP", "s")));
        Assert.Equal(0, Int(h.Exec("EXISTS", "s")));
    }

    [Fact]
    public void Set_algebra()
    {
        h.Exec("SADD", "a", "1", "2", "3");
        h.Exec("SADD", "b", "2", "3", "4");
        Assert.Equal(["2", "3"], Array(h.Exec("SINTER", "a", "b")).Order());
        Assert.Equal(["1", "2", "3", "4"], Array(h.Exec("SUNION", "a", "b")).Order());
        Assert.Equal(["1"], Array(h.Exec("SDIFF", "a", "b")));
        Assert.Empty(Array(h.Exec("SINTER", "a", "missing")));
        Assert.Equal(2, Int(h.Exec("SINTERSTORE", "dst", "a", "b")));
        Assert.Equal(["2", "3"], Array(h.Exec("SMEMBERS", "dst")).Order());
        Assert.Equal(0, Int(h.Exec("SDIFFSTORE", "dst", "a", "a")));
        Assert.Equal(0, Int(h.Exec("EXISTS", "dst")));
        Assert.Equal(1, Int(h.Exec("SINTERCARD", "2", "a", "b", "LIMIT", "1")));
        Assert.Equal(2, Int(h.Exec("SINTERCARD", "2", "a", "b")));
    }

    [Fact]
    public void Random_members()
    {
        h.Exec("SADD", "s", "a", "b", "c");
        Assert.Equal(3, Array(h.Exec("SRANDMEMBER", "s", "5")).Distinct().Count());
        Assert.Equal(7, Array(h.Exec("SRANDMEMBER", "s", "-7")).Length);
        Assert.Equal(2, Array(h.Exec("SPOP", "s", "2")).Length);
        Assert.Equal(1, Int(h.Exec("SCARD", "s")));
    }
}

public class SortedSetCommandTests
{
    private readonly CommandHarness h = new();

    [Fact]
    public void Zadd_flags()
    {
        Assert.Equal(3, Int(h.Exec("ZADD", "z", "1", "a", "2", "b", "3", "c")));
        Assert.Equal(0, Int(h.Exec("ZADD", "z", "NX", "10", "a")));
        Assert.Equal("1", Bulk(h.Exec("ZSCORE", "z", "a")));
        Assert.Equal(1, Int(h.Exec("ZADD", "z", "XX", "CH", "10", "a", "5", "new")));
        Nil(h.Exec("ZSCORE", "z", "new"));
        Assert.Equal(0, Int(h.Exec("ZADD", "z", "GT", "CH", "5", "a")));
        Assert.Equal(1, Int(h.Exec("ZADD", "z", "LT", "CH", "5", "a")));
        Assert.Equal("7.5", Bulk(h.Exec("ZADD", "z", "INCR", "2.5", "a")));
        Nil(h.Exec("ZADD", "z", "NX", "INCR", "1", "a"));
        Assert.Contains("not compatible", Error(h.Exec("ZADD", "z", "NX", "XX", "1", "a")));
        Assert.Contains("not compatible", Error(h.Exec("ZADD", "z", "GT", "LT", "1", "a")));
        Assert.Contains("not a valid float", Error(h.Exec("ZADD", "z", "x", "a")));
        Assert.Contains("wrong number", Error(h.Exec("ZADD", "z", "1")));
        Assert.Contains("syntax", Error(h.Exec("ZADD", "z", "1", "a", "2")));
        Assert.Equal("4.5", Bulk(h.Exec("ZINCRBY", "z", "-3", "a")));
    }

    [Fact]
    public void Ranks_and_ranges()
    {
        h.Exec("ZADD", "z", "1", "a", "2", "b", "3", "c", "4", "d", "5", "e");
        Assert.Equal(2, Int(h.Exec("ZRANK", "z", "c")));
        Assert.Equal(2, Int(h.Exec("ZREVRANK", "z", "c")));
        Assert.Equal(["2", "3"], Array(h.Exec("ZRANK", "z", "c", "WITHSCORE")));
        Nil(h.Exec("ZRANK", "z", "zz"));
        Assert.Equal(["a", "b", "c"], Array(h.Exec("ZRANGE", "z", "0", "2")));
        Assert.Equal(["e", "d"], Array(h.Exec("ZRANGE", "z", "0", "1", "REV")));
        Assert.Equal(["e", "d"], Array(h.Exec("ZREVRANGE", "z", "0", "1")));
        Assert.Equal(["d", "4", "e", "5"], Array(h.Exec("ZRANGE", "z", "-2", "-1", "WITHSCORES")));
        Assert.Equal(["b", "c", "d"], Array(h.Exec("ZRANGEBYSCORE", "z", "2", "4")));
        Assert.Equal(["c", "d"], Array(h.Exec("ZRANGEBYSCORE", "z", "(2", "4")));
        Assert.Equal(["c"], Array(h.Exec("ZRANGE", "z", "2", "4", "BYSCORE", "LIMIT", "1", "1")));
        Assert.Equal(["d", "c", "b"], Array(h.Exec("ZREVRANGEBYSCORE", "z", "4", "2")));
        Assert.Equal(["d", "c"], Array(h.Exec("ZRANGE", "z", "(5", "-inf", "BYSCORE", "REV", "LIMIT", "0", "2")));
        Assert.Equal(["a", "b", "c", "d", "e"], Array(h.Exec("ZRANGEBYSCORE", "z", "-inf", "+inf")));
        Assert.Equal(3, Int(h.Exec("ZCOUNT", "z", "2", "4")));
        Assert.Equal(0, Int(h.Exec("ZCOUNT", "z", "10", "20")));
        Assert.Contains("not a float", Error(h.Exec("ZCOUNT", "z", "x", "1")));
        Assert.Contains("LIMIT is only supported", Error(h.Exec("ZRANGE", "z", "0", "1", "LIMIT", "0", "1")));
    }

    [Fact]
    public void Lex_ranges()
    {
        h.Exec("ZADD", "z", "0", "a", "0", "b", "0", "c", "0", "d");
        Assert.Equal(["a", "b", "c", "d"], Array(h.Exec("ZRANGEBYLEX", "z", "-", "+")));
        Assert.Equal(["b", "c"], Array(h.Exec("ZRANGEBYLEX", "z", "[b", "[c")));
        Assert.Equal(["c"], Array(h.Exec("ZRANGEBYLEX", "z", "(b", "(d")));
        Assert.Equal(["d", "c"], Array(h.Exec("ZREVRANGEBYLEX", "z", "+", "(b")));
        Assert.Equal(2, Int(h.Exec("ZLEXCOUNT", "z", "[b", "[c")));
        Assert.Empty(Array(h.Exec("ZRANGEBYLEX", "z", "+", "-")));
        Assert.Contains("not valid string range", Error(h.Exec("ZRANGEBYLEX", "z", "b", "c")));
        Assert.Equal(2, Int(h.Exec("ZREMRANGEBYLEX", "z", "[a", "[b")));
    }

    [Fact]
    public void Remove_pop_store()
    {
        h.Exec("ZADD", "z", "1", "a", "2", "b", "3", "c", "4", "d");
        Assert.Equal(1, Int(h.Exec("ZREMRANGEBYRANK", "z", "0", "0")));
        Assert.Equal(1, Int(h.Exec("ZREMRANGEBYSCORE", "z", "(3", "+inf")));
        Assert.Equal(["b", "2"], Array(h.Exec("ZPOPMIN", "z")));
        Assert.Equal(["c", "3"], Array(h.Exec("ZPOPMAX", "z", "5")));
        Assert.Equal(0, Int(h.Exec("EXISTS", "z")));

        h.Exec("ZADD", "z1", "1", "a", "2", "b");
        h.Exec("ZADD", "z2", "10", "b", "20", "c");
        h.Exec("SADD", "s", "a");
        Assert.Equal(3, Int(h.Exec("ZUNIONSTORE", "u", "2", "z1", "z2")));
        Assert.Equal(["a", "1", "b", "12", "c", "20"], Array(h.Exec("ZRANGE", "u", "0", "-1", "WITHSCORES")));
        Assert.Equal(1, Int(h.Exec("ZINTERSTORE", "i", "2", "z1", "z2", "WEIGHTS", "1", "2", "AGGREGATE", "MAX")));
        Assert.Equal("20", Bulk(h.Exec("ZSCORE", "i", "b")));
        Assert.Equal(1, Int(h.Exec("ZINTERSTORE", "i2", "2", "z1", "s")));
        Assert.Equal("2", Bulk(h.Exec("ZSCORE", "i2", "a")));
        Assert.Equal(0, Int(h.Exec("ZINTERSTORE", "i3", "2", "z1", "missing")));
    }

    [Fact]
    public void Resp3_scores_are_doubles_and_withscores_pairs()
    {
        h.Exec("ZADD", "z", "1.5", "a", "2", "b");
        h.Exec("HELLO", "3");
        Assert.Equal(RedisClone.Protocol.RespPrefix.Double, h.Exec("ZSCORE", "z", "a").Type);
        var r = h.Exec("ZRANGE", "z", "0", "-1", "WITHSCORES");
        Assert.Equal(2, r.Items!.Length);
        Assert.Equal(2, r.Items[0].Items!.Length);
        Assert.Equal(1.5, r.Items[0].Items![1].Double);
    }

    [Fact]
    public void Zmscore_zcard_zrem_zscan()
    {
        h.Exec("ZADD", "z", "1", "a", "2", "b");
        Assert.Equal(["1", null], Array(h.Exec("ZMSCORE", "z", "a", "nope")));
        Assert.Equal(2, Int(h.Exec("ZCARD", "z")));
        Assert.Equal(["a", "1", "b", "2"], Array(h.Exec("ZSCAN", "z", "0").Items![1]));
        Assert.Equal(2, Int(h.Exec("ZREM", "z", "a", "b", "c")));
        Assert.Equal(0, Int(h.Exec("ZCARD", "z")));
    }
}
