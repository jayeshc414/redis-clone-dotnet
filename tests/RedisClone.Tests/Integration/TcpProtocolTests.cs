using System.Text;
using RedisClone.Tests.Support;
using static RedisClone.Tests.Support.RespAssert;

namespace RedisClone.Tests.Integration;

/// <summary>Protocol behaviour over a real socket: pipelining, fragmentation, errors, concurrency.</summary>
public class TcpProtocolTests(ServerFixture fx) : IClassFixture<ServerFixture>
{
    [Fact]
    public void Pipelined_commands_reply_in_order()
    {
        using var c = new RawClient(fx.Port);
        var sb = new StringBuilder();
        for (int i = 0; i < 5000; i++) sb.Append(Encoding.ASCII.GetString(CommandHarness.Encode("SET", $"pipe:{i}", i.ToString())));
        for (int i = 0; i < 5000; i++) sb.Append(Encoding.ASCII.GetString(CommandHarness.Encode("GET", $"pipe:{i}")));
        c.Send(sb.ToString()); // larger than one batch (1024 cmds) and many socket reads
        for (int i = 0; i < 5000; i++) Ok(c.Read());
        for (int i = 0; i < 5000; i++) Assert.Equal(i.ToString(), Bulk(c.Read()));
    }

    [Fact]
    public void Command_split_into_single_bytes_is_reassembled()
    {
        using var c = new RawClient(fx.Port);
        foreach (var b in CommandHarness.Encode("SET", "frag", "mented value"))
        {
            c.Send([b]);
        }

        Ok(c.Read());
        Assert.Equal("mented value", Bulk(c.Command("GET", "frag")));
    }

    [Fact]
    public void Large_value_roundtrip()
    {
        using var c = new RawClient(fx.Port);
        var big = new string('x', 5 * 1024 * 1024);
        Ok(c.Command("SET", "big", big));
        Assert.Equal(big, Bulk(c.Command("GET", "big")));
    }

    [Fact]
    public void Inline_commands_work()
    {
        using var c = new RawClient(fx.Port);
        c.Send("PING\r\n");
        Assert.Equal("PONG", Simple(c.Read()));
        c.Send("SET inline \"hello world\"\r\nGET inline\r\n");
        Ok(c.Read());
        Assert.Equal("hello world", Bulk(c.Read()));
    }

    [Fact]
    public void Protocol_error_replies_then_closes()
    {
        using var c = new RawClient(fx.Port);
        c.Send("*1\r\n+PING\r\n");
        Assert.Contains("Protocol error", Error(c.Read()));
        Assert.True(c.IsClosedByServer());
    }

    [Fact]
    public void Commands_before_a_protocol_error_still_execute()
    {
        using var c = new RawClient(fx.Port);
        c.Send(Encoding.ASCII.GetString(CommandHarness.Encode("SET", "before-error", "1")) + "*1\r\n:bad\r\n");
        Ok(c.Read());
        Error(c.Read());
        using var c2 = new RawClient(fx.Port);
        Assert.Equal("1", Bulk(c2.Command("GET", "before-error")));
    }

    [Fact]
    public void Quit_closes_after_ok()
    {
        using var c = new RawClient(fx.Port);
        Ok(c.Command("QUIT"));
        Assert.True(c.IsClosedByServer());
    }

    [Fact]
    public async Task Concurrent_incr_from_many_clients_is_atomic()
    {
        const int clients = 16, perClient = 500;
        await Task.WhenAll(Enumerable.Range(0, clients).Select(_ => Task.Run(() =>
        {
            using var c = new RawClient(fx.Port);
            for (int i = 0; i < perClient; i++) c.Command("INCR", "atomic-counter");
        })));

        using var check = new RawClient(fx.Port);
        Assert.Equal((clients * perClient).ToString(), Bulk(check.Command("GET", "atomic-counter")));
    }

    [Fact]
    public void Resp3_over_the_wire()
    {
        using var c = new RawClient(fx.Port);
        Assert.Equal(RedisClone.Protocol.RespPrefix.Map, c.Command("HELLO", "3").Type);
        Assert.Equal(RedisClone.Protocol.RespPrefix.Null, c.Command("GET", "resp3-missing").Type);
    }
}
