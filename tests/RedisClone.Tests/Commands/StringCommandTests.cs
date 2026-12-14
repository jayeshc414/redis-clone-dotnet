using RedisClone.Tests.Support;
using static RedisClone.Tests.Support.RespAssert;

namespace RedisClone.Tests.Commands;

public class StringCommandTests
{
    private readonly CommandHarness h = new();

    [Fact]
    public void Get_set_roundtrip_and_missing_is_nil()
    {
        Nil(h.Exec("GET", "k"));
        Ok(h.Exec("SET", "k", "v"));
        Assert.Equal("v", Bulk(h.Exec("GET", "k")));
        Ok(h.Exec("set", "k", "binary\r\nvalue"));
        Assert.Equal("binary\r\nvalue", Bulk(h.Exec("get", "k")));
    }

    [Fact]
    public void Set_nx_xx_get()
    {
        Nil(h.Exec("SET", "k", "1", "XX"));
        Ok(h.Exec("SET", "k", "1", "NX"));
        Nil(h.Exec("SET", "k", "2", "NX"));
        Ok(h.Exec("SET", "k", "3", "XX"));
        Assert.Equal("3", Bulk(h.Exec("SET", "k", "4", "GET")));
        Assert.Equal("4", Bulk(h.Exec("GET", "k")));
        Assert.Contains("syntax", Error(h.Exec("SET", "k", "1", "NX", "XX")));
    }

    [Fact]
    public void Set_with_expiry_options()
    {
        Ok(h.Exec("SET", "k", "v", "EX", "10"));
        Assert.Equal(10, Int(h.Exec("TTL", "k")));
        Ok(h.Exec("SET", "k", "v", "PX", "1500"));
        Assert.Equal(1500, Int(h.Exec("PTTL", "k")));
        Ok(h.Exec("SET", "k", "v2", "KEEPTTL"));
        Assert.Equal(1500, Int(h.Exec("PTTL", "k")));
        Ok(h.Exec("SET", "k", "v3"));
        Assert.Equal(-1, Int(h.Exec("TTL", "k")));

        long at = h.Time.NowMs + 5000;
        Ok(h.Exec("SET", "k", "v", "PXAT", at.ToString()));
        Assert.Equal(at, Int(h.Exec("PEXPIRETIME", "k")));
        Ok(h.Exec("SET", "k", "v", "EXAT", "1")); // in the past: key is gone
        Nil(h.Exec("GET", "k"));

        Assert.Equal("ERR invalid expire time in 'set' command", Error(h.Exec("SET", "k", "v", "EX", "0")));
        Assert.Equal("ERR invalid expire time in 'set' command", Error(h.Exec("SET", "k", "v", "EX", "9223372036854775807")));
        Assert.Contains("not an integer", Error(h.Exec("SET", "k", "v", "EX", "abc")));
        Assert.Contains("syntax", Error(h.Exec("SET", "k", "v", "EX", "1", "PX", "1")));
        Assert.Contains("syntax", Error(h.Exec("SET", "k", "v", "KEEPTTL", "EX", "1")));
        Assert.Contains("syntax", Error(h.Exec("SET", "k", "v", "EX")));
    }

    [Fact]
    public void Keys_expire_with_the_clock()
    {
        Ok(h.Exec("SET", "k", "v", "PX", "100"));
        h.Time.Advance(TimeSpan.FromMilliseconds(99));
        Assert.Equal("v", Bulk(h.Exec("GET", "k")));
        h.Time.Advance(TimeSpan.FromMilliseconds(1));
        Nil(h.Exec("GET", "k"));
        Assert.Equal(0, Int(h.Exec("EXISTS", "k")));
    }

    [Fact]
    public void Incr_family()
    {
        Assert.Equal(1, Int(h.Exec("INCR", "c")));
        Assert.Equal(11, Int(h.Exec("INCRBY", "c", "10")));
        Assert.Equal(10, Int(h.Exec("DECR", "c")));
        Assert.Equal(5, Int(h.Exec("DECRBY", "c", "5")));
        Assert.Equal("int", Bulk(h.Exec("OBJECT", "ENCODING", "c")));
        Assert.Equal("5", Bulk(h.Exec("GET", "c")));

        Ok(h.Exec("SET", "c", "41"));
        Assert.Equal(42, Int(h.Exec("INCR", "c")));

        Ok(h.Exec("SET", "s", "abc"));
        Assert.Equal("ERR value is not an integer or out of range", Error(h.Exec("INCR", "s")));
        Ok(h.Exec("SET", "s", "007"));
        Assert.Contains("not an integer", Error(h.Exec("INCR", "s")));

        Ok(h.Exec("SET", "max", long.MaxValue.ToString()));
        Assert.Equal("ERR increment or decrement would overflow", Error(h.Exec("INCR", "max")));
        Assert.Equal("ERR decrement would overflow", Error(h.Exec("DECRBY", "c", long.MinValue.ToString())));
    }

    [Fact]
    public void Incr_preserves_ttl()
    {
        Ok(h.Exec("SET", "c", "1", "EX", "100"));
        h.Exec("INCR", "c");
        Assert.Equal(100, Int(h.Exec("TTL", "c")));
    }

    [Fact]
    public void Incrbyfloat()
    {
        Assert.Equal("10.5", Bulk(h.Exec("INCRBYFLOAT", "f", "10.5")));
        Assert.Equal("10.6", Bulk(h.Exec("INCRBYFLOAT", "f", "0.1")));
        Assert.Equal("5.6", Bulk(h.Exec("INCRBYFLOAT", "f", "-5")));
        Assert.Contains("not a valid float", Error(h.Exec("INCRBYFLOAT", "f", "x")));
        Assert.Contains("NaN or Infinity", Error(h.Exec("INCRBYFLOAT", "f", "inf")));
    }

    [Fact]
    public void Mget_mset_msetnx()
    {
        Ok(h.Exec("MSET", "a", "1", "b", "2"));
        Assert.Equal(["1", "2", null], Array(h.Exec("MGET", "a", "b", "c")));
        Assert.Equal("ERR wrong number of arguments for 'mset' command", Error(h.Exec("MSET", "a", "1", "b")));
        Assert.Equal(0, Int(h.Exec("MSETNX", "a", "x", "z", "y")));
        Nil(h.Exec("GET", "z"));
        Assert.Equal(1, Int(h.Exec("MSETNX", "y", "1", "z", "2")));
    }

    [Fact]
    public void Misc_string_commands()
    {
        Assert.Equal(1, Int(h.Exec("SETNX", "k", "a")));
        Assert.Equal(0, Int(h.Exec("SETNX", "k", "b")));
        Assert.Equal(3, Int(h.Exec("APPEND", "k", "bc")));
        Assert.Equal(3, Int(h.Exec("STRLEN", "k")));
        Assert.Equal(0, Int(h.Exec("STRLEN", "nope")));
        Assert.Equal("bc", Bulk(h.Exec("GETRANGE", "k", "1", "-1")));
        Assert.Equal("", Bulk(h.Exec("GETRANGE", "k", "5", "10")));
        Assert.Equal(6, Int(h.Exec("SETRANGE", "k", "4", "xy")));
        Assert.Equal("abc\0xy", Bulk(h.Exec("GET", "k")));
        Assert.Equal("abc\0xy", Bulk(h.Exec("GETSET", "k", "new")));
        Assert.Equal("new", Bulk(h.Exec("GETDEL", "k")));
        Nil(h.Exec("GET", "k"));

        Ok(h.Exec("SETEX", "e", "10", "v"));
        Assert.Equal(10, Int(h.Exec("TTL", "e")));
        Ok(h.Exec("PSETEX", "e", "500", "v"));
        Assert.Equal(500, Int(h.Exec("PTTL", "e")));
        Assert.Equal("v", Bulk(h.Exec("GETEX", "e", "PERSIST")));
        Assert.Equal(-1, Int(h.Exec("TTL", "e")));
        Assert.Equal("v", Bulk(h.Exec("GETEX", "e", "EX", "50")));
        Assert.Equal(50, Int(h.Exec("TTL", "e")));
        Assert.Equal(2, Int(h.Exec("APPEND", "n", "12")));
        Assert.Equal(13, Int(h.Exec("INCR", "n")));
        Assert.Equal(4, Int(h.Exec("APPEND", "n", "45")));
        Assert.Equal("1345", Bulk(h.Exec("GET", "n")));
    }

    [Fact]
    public void Stored_values_do_not_alias_the_network_buffer()
    {
        // Run SET from a buffer, then scribble over that buffer: the stored value must not change.
        var payload = CommandHarness.Encode("SET", "k", "original");
        h.Run(h.Client, payload);
        System.Array.Fill(payload, (byte)'X');
        Assert.Equal("original", Bulk(h.Exec("GET", "k")));
    }
}
