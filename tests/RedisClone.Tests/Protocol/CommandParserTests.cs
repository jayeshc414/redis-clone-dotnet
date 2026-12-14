using System.Buffers;
using System.Text;
using RedisClone.Protocol;
using RedisClone.Tests.Support;

namespace RedisClone.Tests.Protocol;

public class CommandParserTests
{
    private static byte[] B(string s) => Encoding.UTF8.GetBytes(s);

    private static List<string[]> ParseAll(ReadOnlySequence<byte> seq, out ParseStatus last, out long remaining)
    {
        var batch = new RequestBatch();
        ParseStatus status;
        while ((status = CommandParser.TryParse(ref seq, batch, out _)) == ParseStatus.Complete && !seq.IsEmpty) { }
        last = status;
        remaining = seq.Length;
        var result = new List<string[]>();
        for (int i = 0; i < batch.Count; i++)
        {
            var args = batch[i];
            var arr = new string[args.Length];
            for (int j = 0; j < args.Length; j++) arr[j] = Encoding.UTF8.GetString(args[j].Span);
            result.Add(arr);
        }

        return result;
    }

    [Fact]
    public void Parses_multibulk_command()
    {
        var cmds = ParseAll(new ReadOnlySequence<byte>(B("*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n")), out var st, out var rem);
        Assert.Equal(ParseStatus.Complete, st);
        Assert.Equal(0, rem);
        Assert.Equal(["SET", "key", "value"], Assert.Single(cmds));
    }

    [Fact]
    public void Parses_pipelined_commands()
    {
        var cmds = ParseAll(new ReadOnlySequence<byte>(B("*1\r\n$4\r\nPING\r\n*2\r\n$3\r\nGET\r\n$1\r\nk\r\nECHO hi\r\n")), out _, out _);
        Assert.Equal(3, cmds.Count);
        Assert.Equal(["ECHO", "hi"], cmds[2]);
    }

    [Fact]
    public void Binary_safe_payload_with_crlf_inside()
    {
        var cmds = ParseAll(new ReadOnlySequence<byte>(B("*2\r\n$4\r\nECHO\r\n$4\r\na\r\nb\r\n")), out _, out _);
        Assert.Equal("a\r\nb", cmds[0][1]);
    }

    [Fact]
    public void Empty_bulk_string_is_valid()
    {
        var cmds = ParseAll(new ReadOnlySequence<byte>(B("*2\r\n$3\r\nSET\r\n$0\r\n\r\n")), out _, out _);
        Assert.Equal("", cmds[0][1]);
    }

    [Theory]
    [InlineData("*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n")]
    [InlineData("*2\r\n$4\r\nECHO\r\n$12\r\nhello\r\nworld\r\n")]
    [InlineData("SET key \"va lue\"\r\n")]
    [InlineData("*1\r\n$4\r\nPING\r\n")]
    public void Every_split_point_yields_incomplete_then_same_result(string text)
    {
        var data = B(text);
        var expected = ParseAll(new ReadOnlySequence<byte>(data), out _, out _);

        for (int cut = 1; cut < data.Length; cut++)
        {
            // Prefix alone must be Incomplete and consume nothing.
            var prefix = new ReadOnlySequence<byte>(data[..cut]);
            var batch = new RequestBatch();
            var before = prefix;
            Assert.Equal(ParseStatus.Incomplete, CommandParser.TryParse(ref prefix, batch, out _));
            Assert.Equal(before.Length, prefix.Length);
            Assert.Equal(0, batch.Count);

            // Two segments split at the cut must parse identically.
            var got = ParseAll(SequenceBuilder.SplitAt(data, cut), out var st, out _);
            Assert.Equal(ParseStatus.Complete, st);
            Assert.Equal(expected, got);
        }

        Assert.Equal(expected, ParseAll(SequenceBuilder.OneBytePerSegment(data), out _, out _));
    }

    [Theory]
    [InlineData("GET key\r\n", new[] { "GET", "key" })]
    [InlineData("GET key\n", new[] { "GET", "key" })]
    [InlineData("  SET   a   b  \r\n", new[] { "SET", "a", "b" })]
    [InlineData("SET k \"a\\nb\\x41\"\r\n", new[] { "SET", "k", "a\nbA" })]
    [InlineData("SET k 'it\\'s'\r\n", new[] { "SET", "k", "it's" })]
    [InlineData("SET k \"\"\r\n", new[] { "SET", "k", "" })]
    public void Parses_inline(string text, string[] expected)
    {
        var cmds = ParseAll(new ReadOnlySequence<byte>(B(text)), out var st, out _);
        Assert.Equal(ParseStatus.Complete, st);
        Assert.Equal(expected, Assert.Single(cmds));
    }

    [Theory]
    [InlineData("\r\n")]
    [InlineData("*0\r\n")]
    [InlineData("*-1\r\n")]
    public void Empty_commands_are_consumed_and_ignored(string text)
    {
        var seq = new ReadOnlySequence<byte>(B(text));
        var batch = new RequestBatch();
        Assert.Equal(ParseStatus.Complete, CommandParser.TryParse(ref seq, batch, out _));
        Assert.True(seq.IsEmpty);
        Assert.Equal(0, batch.Count);
    }

    [Theory]
    [InlineData("*2\r\n+OK\r\n", "expected '$', got '+'")]
    [InlineData("*1\r\n$-5\r\n", "invalid bulk length")]
    [InlineData("*1\r\n$3\r\nabcd\r\n", "invalid bulk length")]
    [InlineData("*x\r\n", "invalid multibulk length")]
    [InlineData("*99999999999\r\n", "invalid multibulk length")]
    [InlineData("*1\r\n$999999999999\r\n", "invalid bulk length")]
    [InlineData("SET \"abc\r\n", "unbalanced quotes")]
    [InlineData("SET \"abc\"def\r\n", "unbalanced quotes")]
    public void Protocol_errors(string text, string fragment)
    {
        var seq = new ReadOnlySequence<byte>(B(text));
        var batch = new RequestBatch();
        Assert.Equal(ParseStatus.Error, CommandParser.TryParse(ref seq, batch, out var error));
        Assert.Contains(fragment, error);
        Assert.Equal(0, batch.Count);
    }

    [Fact]
    public void Header_without_crlf_is_rejected_after_limit()
    {
        var seq = new ReadOnlySequence<byte>(B("*" + new string('1', 40)));
        Assert.Equal(ParseStatus.Error, CommandParser.TryParse(ref seq, new RequestBatch(), out _));
    }

    [Fact]
    public void Inline_request_without_newline_is_rejected_after_limit()
    {
        var seq = new ReadOnlySequence<byte>(new byte[RespLimits.MaxInlineLength + 1].Select(_ => (byte)'a').ToArray());
        Assert.Equal(ParseStatus.Error, CommandParser.TryParse(ref seq, new RequestBatch(), out var e));
        Assert.Contains("too big inline", e);
    }

    [Fact]
    public void Single_segment_args_are_zero_copy_views_of_the_input()
    {
        var data = B("*2\r\n$4\r\nECHO\r\n$5\r\nhello\r\n");
        var seq = new ReadOnlySequence<byte>(data);
        var batch = new RequestBatch();
        CommandParser.TryParse(ref seq, batch, out _);
        Assert.True(System.Runtime.InteropServices.MemoryMarshal.TryGetArray(batch[0][1], out var seg));
        Assert.Same(data, seg.Array);
        Assert.True(batch.Arena.IsEmpty);
    }

    [Fact]
    public void Cross_segment_args_are_copied_to_the_arena_and_released_on_reset()
    {
        var data = B("*2\r\n$4\r\nECHO\r\n$5\r\nhello\r\n");
        var seq = SequenceBuilder.SplitAt(data, data.Length - 4);
        var batch = new RequestBatch();
        CommandParser.TryParse(ref seq, batch, out _);
        Assert.Equal("hello", Encoding.UTF8.GetString(batch[0][1].Span));
        Assert.False(batch.Arena.IsEmpty);
        batch.Reset();
        Assert.True(batch.Arena.IsEmpty);
        Assert.Equal(0, batch.Count);
    }

    [Fact]
    public void Large_value_spanning_many_segments()
    {
        var value = new string('v', 100_000);
        var data = B($"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n${value.Length}\r\n{value}\r\n");
        var chunks = data.Chunk(1000).ToArray();
        var cmds = ParseAll(SequenceBuilder.Create(chunks), out var st, out _);
        Assert.Equal(ParseStatus.Complete, st);
        Assert.Equal(value, cmds[0][2]);
    }

    [Fact]
    public void Many_commands_grow_internal_arrays()
    {
        var sb = new StringBuilder();
        for (int i = 0; i < 500; i++) sb.Append($"*3\r\n$3\r\nSET\r\n$2\r\nk{i % 10}\r\n$1\r\nv\r\n");
        var cmds = ParseAll(new ReadOnlySequence<byte>(B(sb.ToString())), out _, out _);
        Assert.Equal(500, cmds.Count);
    }
}
