using System.Buffers;
using System.Text;
using RedisClone.Protocol;
using RedisClone.Tests.Support;

namespace RedisClone.Tests.Protocol;

public class RespReaderTests
{
    private static byte[] B(string s) => Encoding.UTF8.GetBytes(s);

    [Theory]
    [InlineData("+OK\r\n", RespPrefix.SimpleString, "OK")]
    [InlineData("-ERR bad\r\n", RespPrefix.Error, "ERR bad")]
    [InlineData(":-42\r\n", RespPrefix.Integer, "-42")]
    [InlineData("$5\r\nhello\r\n", RespPrefix.BulkString, "hello")]
    [InlineData("$-1\r\n", RespPrefix.BulkString, "(nil)")]
    [InlineData("*-1\r\n", RespPrefix.Array, "(nil)")]
    [InlineData("_\r\n", RespPrefix.Null, "(nil)")]
    [InlineData(",3.25\r\n", RespPrefix.Double, "3.25")]
    [InlineData(",inf\r\n", RespPrefix.Double, "Infinity")]
    [InlineData("#t\r\n", RespPrefix.Boolean, "true")]
    [InlineData("(3492890328409238509324850943850943825024385\r\n", RespPrefix.BigNumber, "3492890328409238509324850943850943825024385")]
    [InlineData("!5\r\nERR x\r\n", RespPrefix.BlobError, "ERR x")]
    [InlineData("=7\r\ntxt:abc\r\n", RespPrefix.VerbatimString, "txt:abc")]
    [InlineData("*2\r\n:1\r\n$1\r\na\r\n", RespPrefix.Array, "[1, a]")]
    [InlineData("%1\r\n+k\r\n:1\r\n", RespPrefix.Map, "[k, 1]")]
    [InlineData("~2\r\n+a\r\n+b\r\n", RespPrefix.Set, "[a, b]")]
    [InlineData(">2\r\n+message\r\n+x\r\n", RespPrefix.Push, "[message, x]")]
    public void Reads_all_types(string text, RespPrefix type, string rendered)
    {
        var v = RespReader.Parse(B(text));
        Assert.Equal(type, v.Type);
        Assert.Equal(rendered, v.ToString());
    }

    [Fact]
    public void Attributes_attach_to_following_value()
    {
        var v = RespReader.Parse(B("|1\r\n+ttl\r\n:3600\r\n$1\r\nv\r\n"));
        Assert.Equal(RespPrefix.BulkString, v.Type);
        Assert.Equal("v", v.AsString());
        Assert.Equal("[ttl, 3600]", v.Attributes!.ToString());
    }

    [Fact]
    public void Nested_aggregates_split_at_every_point()
    {
        var data = B("*3\r\n%1\r\n+a\r\n~1\r\n:1\r\n$4\r\nb\r\nc\r\n>1\r\n_\r\n");
        for (int cut = 1; cut < data.Length; cut++)
        {
            var prefix = new ReadOnlySequence<byte>(data[..cut]);
            Assert.Equal(ParseStatus.Incomplete, RespReader.TrySkip(ref prefix));

            var split = SequenceBuilder.SplitAt(data, cut);
            Assert.Equal(ParseStatus.Complete, RespReader.TryRead(ref split, out var v));
            Assert.True(split.IsEmpty);
            Assert.Equal("[[a, [1]], b\r\nc, [(nil)]]", v!.ToString());
        }
    }

    [Theory]
    [InlineData("?\r\n")]
    [InlineData("#x\r\n")]
    [InlineData(",abc\r\n")]
    [InlineData("$3\r\nabcX\r\n")]
    [InlineData("*-2\r\n")]
    [InlineData("_x\r\n")]
    public void Rejects_malformed(string text)
    {
        var seq = new ReadOnlySequence<byte>(B(text));
        Assert.Equal(ParseStatus.Error, RespReader.TrySkip(ref seq));
    }

    [Fact]
    public void Rejects_excessive_nesting()
    {
        var text = string.Concat(Enumerable.Repeat("*1\r\n", RespLimits.MaxNestingDepth + 2)) + ":1\r\n";
        var seq = new ReadOnlySequence<byte>(B(text));
        Assert.Equal(ParseStatus.Error, RespReader.TrySkip(ref seq));
    }

    [Theory]
    [InlineData("1.5", 1.5)]
    [InlineData("-inf", double.NegativeInfinity)]
    [InlineData("+INF", double.PositiveInfinity)]
    [InlineData("1e3", 1000d)]
    public void Parses_doubles(string s, double expected)
    {
        Assert.True(RespReader.TryParseDouble(B(s), out var d));
        Assert.Equal(expected, d);
    }

    [Theory]
    [InlineData(" 1")]
    [InlineData("nan")]
    [InlineData("")]
    [InlineData("1.2.3")]
    public void Rejects_bad_doubles(string s) => Assert.False(RespReader.TryParseDouble(B(s), out _));
}
