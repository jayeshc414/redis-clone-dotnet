using System.Buffers;
using System.Text;
using BenchmarkDotNet.Attributes;
using RedisClone.Buffers;
using RedisClone.Protocol;

namespace RedisClone.Benchmarks;

/// <summary>
/// Request parsing cost. The interesting column is "Allocated": a steady-state server must parse
/// without producing garbage, otherwise GC pauses show up in tail latency.
/// </summary>
[MemoryDiagnoser]
public class ParserBenchmarks
{
    private readonly RequestBatch _batch = new();
    private ReadOnlySequence<byte> _set;
    private ReadOnlySequence<byte> _pipeline;
    private ReadOnlySequence<byte> _split;
    private ReadOnlySequence<byte> _inline;

    [GlobalSetup]
    public void Setup()
    {
        _set = new(Encoding.ASCII.GetBytes("*3\r\n$3\r\nSET\r\n$16\r\nkey:000000000001\r\n$32\r\nvalue-value-value-value-value-va\r\n"));
        var sb = new StringBuilder();
        for (int i = 0; i < 100; i++) sb.Append("*2\r\n$3\r\nGET\r\n$16\r\nkey:000000000001\r\n");
        _pipeline = new(Encoding.ASCII.GetBytes(sb.ToString()));
        var data = _set.ToArray();
        _split = SegmentedSequence.Create(data[..30], data[30..]);
        _inline = new(Encoding.ASCII.GetBytes("SET key:000000000001 value-value-value\r\n"));
    }

    [Benchmark(Baseline = true, Description = "SET (1 segment)")]
    public int SingleCommand() => ParseAll(_set);

    [Benchmark(Description = "SET (arg split across segments)")]
    public int SplitCommand() => ParseAll(_split);

    [Benchmark(Description = "100 pipelined GETs", OperationsPerInvoke = 100)]
    public int Pipeline() => ParseAll(_pipeline);

    [Benchmark(Description = "Inline SET")]
    public int Inline() => ParseAll(_inline);

    private int ParseAll(ReadOnlySequence<byte> seq)
    {
        _batch.Reset();
        while (!seq.IsEmpty && CommandParser.TryParse(ref seq, _batch, out _) == ParseStatus.Complete) { }
        return _batch.Count;
    }
}

[MemoryDiagnoser]
public class WriterBenchmarks
{
    private readonly PooledBufferWriter _buffer = new();
    private RespWriter _writer = null!;
    private readonly byte[] _value = Encoding.ASCII.GetBytes("value-value-value-value-value-va");

    [GlobalSetup]
    public void Setup() => _writer = new RespWriter(_buffer);

    [Benchmark(Description = "Bulk string 32B")]
    public int Bulk()
    {
        _buffer.Reset();
        _writer.WriteBulkString(_value);
        return _buffer.WrittenCount;
    }

    [Benchmark(Description = "Integer (cached)")]
    public int SmallInt()
    {
        _buffer.Reset();
        _writer.WriteInteger(42);
        return _buffer.WrittenCount;
    }

    [Benchmark(Description = "Integer (formatted)")]
    public int LargeInt()
    {
        _buffer.Reset();
        _writer.WriteInteger(1_234_567_890_123);
        return _buffer.WrittenCount;
    }

    [Benchmark(Description = "Double")]
    public int Double()
    {
        _buffer.Reset();
        _writer.WriteDouble(3.14159);
        return _buffer.WrittenCount;
    }
}

internal static class SegmentedSequence
{
    private sealed class Segment : ReadOnlySequenceSegment<byte>
    {
        public Segment(ReadOnlyMemory<byte> m, Segment? prev)
        {
            Memory = m;
            if (prev is not null) { RunningIndex = prev.RunningIndex + prev.Memory.Length; prev.Next = this; }
        }
    }

    public static ReadOnlySequence<byte> Create(byte[] a, byte[] b)
    {
        var first = new Segment(a, null);
        var last = new Segment(b, first);
        return new ReadOnlySequence<byte>(first, 0, last, b.Length);
    }
}
