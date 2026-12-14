using System.Text;
using RedisClone.Buffers;
using RedisClone.Protocol;

namespace RedisClone.Tests.Protocol;

public class RespWriterTests
{
    private static string Render(int protocol, Action<RespWriter> write)
    {
        using var buf = new PooledBufferWriter(16);
        var w = new RespWriter(buf) { Protocol = protocol };
        write(w);
        return Encoding.UTF8.GetString(buf.WrittenSpan);
    }

    [Theory]
    [InlineData(2, "$-1\r\n")]
    [InlineData(3, "_\r\n")]
    public void Null_depends_on_protocol(int proto, string expected) => Assert.Equal(expected, Render(proto, w => w.WriteNull()));

    [Theory]
    [InlineData(2, "*4\r\n")]
    [InlineData(3, "%2\r\n")]
    public void Map_header_downgrades_to_flat_array(int proto, string expected) => Assert.Equal(expected, Render(proto, w => w.WriteMapHeader(2)));

    [Theory]
    [InlineData(2, "$3\r\n1.5\r\n")]
    [InlineData(3, ",1.5\r\n")]
    public void Double_downgrades_to_bulk(int proto, string expected) => Assert.Equal(expected, Render(proto, w => w.WriteDouble(1.5)));

    [Theory]
    [InlineData(double.PositiveInfinity, "inf")]
    [InlineData(double.NegativeInfinity, "-inf")]
    [InlineData(1e20, "1e+20")]
    [InlineData(0.1, "0.1")]
    [InlineData(3.0, "3")]
    public void Double_formatting_matches_redis(double v, string expected)
    {
        Span<byte> tmp = stackalloc byte[32];
        int n = RespWriter.FormatDouble(v, tmp);
        Assert.Equal(expected, Encoding.ASCII.GetString(tmp[..n]));
    }

    [Theory]
    [InlineData(0L, ":0\r\n")]
    [InlineData(1023L, ":1023\r\n")]
    [InlineData(1024L, ":1024\r\n")]
    [InlineData(-1L, ":-1\r\n")]
    [InlineData(long.MinValue, ":-9223372036854775808\r\n")]
    public void Integers(long v, string expected) => Assert.Equal(expected, Render(2, w => w.WriteInteger(v)));

    [Fact]
    public void Misc_types()
    {
        Assert.Equal("+OK\r\n", Render(2, w => w.WriteOk()));
        Assert.Equal("-ERR x\r\n", Render(2, w => w.WriteError("ERR x")));
        Assert.Equal("$5\r\nhello\r\n", Render(2, w => w.WriteBulkString("hello")));
        Assert.Equal("$2\r\n42\r\n", Render(2, w => w.WriteBulkString(42L)));
        Assert.Equal("#t\r\n", Render(3, w => w.WriteBoolean(true)));
        Assert.Equal(":0\r\n", Render(2, w => w.WriteBoolean(false)));
        Assert.Equal(">3\r\n", Render(3, w => w.WritePushHeader(3)));
        Assert.Equal("*3\r\n", Render(2, w => w.WritePushHeader(3)));
        Assert.Equal("~1\r\n", Render(3, w => w.WriteSetHeader(1)));
        Assert.Equal("*-1\r\n", Render(2, w => w.WriteNullArray()));
        Assert.Equal("=6\r\ntxt:hi\r\n", Render(3, w => w.WriteVerbatimText("hi")));
        Assert.Equal("$2\r\nhi\r\n", Render(2, w => w.WriteVerbatimText("hi")));
    }

    [Fact]
    public void Large_bulk_grows_buffer_and_reset_shrinks_it()
    {
        using var buf = new PooledBufferWriter(16, retainLimit: 64 * 1024);
        var w = new RespWriter(buf);
        var payload = new byte[200_000];
        w.WriteBulkString(payload);
        Assert.Equal(200_000 + "$200000\r\n\r\n".Length, buf.WrittenCount);
        Assert.True(buf.Capacity >= 200_000);
        buf.Reset();
        Assert.True(buf.Capacity < 64 * 1024);
    }

    [Fact]
    public void Written_output_round_trips_through_reader()
    {
        var text = Render(3, w =>
        {
            w.WriteArrayHeader(3);
            w.WriteMapHeader(1);
            w.WriteBulkString("k");
            w.WriteDouble(2.5);
            w.WriteNull();
            w.WriteInteger(7);
        });
        Assert.Equal("[[k, 2.5], (nil), 7]", RespReader.Parse(Encoding.UTF8.GetBytes(text)).ToString());
    }
}
