using System.Buffers;

namespace RedisClone.Tests.Support;

/// <summary>Builds multi-segment sequences so tests can exercise every segment-boundary code path.</summary>
public static class SequenceBuilder
{
    private sealed class Segment : ReadOnlySequenceSegment<byte>
    {
        public Segment(ReadOnlyMemory<byte> memory, Segment? previous)
        {
            Memory = memory;
            if (previous is not null)
            {
                RunningIndex = previous.RunningIndex + previous.Memory.Length;
                previous.Next = this;
            }
        }
    }

    public static ReadOnlySequence<byte> Create(params byte[][] chunks)
    {
        if (chunks.Length == 1) return new ReadOnlySequence<byte>(chunks[0]);
        Segment? first = null, last = null;
        foreach (var c in chunks)
        {
            last = new Segment(c, last);
            first ??= last;
        }

        return new ReadOnlySequence<byte>(first!, 0, last!, last!.Memory.Length);
    }

    /// <summary>Splits <paramref name="data"/> into two segments at <paramref name="at"/>.</summary>
    public static ReadOnlySequence<byte> SplitAt(byte[] data, int at) =>
        Create(data[..at], data[at..]);

    /// <summary>One segment per byte: the worst case for any parser.</summary>
    public static ReadOnlySequence<byte> OneBytePerSegment(byte[] data) =>
        Create(data.Select(b => new[] { b }).ToArray());
}
