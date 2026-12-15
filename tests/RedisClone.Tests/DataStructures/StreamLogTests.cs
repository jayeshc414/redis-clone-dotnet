using RedisClone.Storage;

namespace RedisClone.Tests.DataStructures;

public class StreamLogTests
{
    private static StreamLog Build(int n, int step = 1)
    {
        var log = new StreamLog();
        for (int i = 1; i <= n; i++) log.Append(new StreamEntry(new StreamId((ulong)(i * step), 0), []));
        return log;
    }

    private static ulong[] Ms(IEnumerable<StreamEntry> e) => e.Select(x => x.Id.Ms).ToArray();

    [Theory]
    [InlineData(1)]
    [InlineData(99)]
    [InlineData(100)]
    [InlineData(101)]
    [InlineData(350)]
    public void Ranges_match_a_naive_filter(int n)
    {
        var log = Build(n, step: 2); // even IDs only, so odd bounds fall between entries
        var all = Enumerable.Range(1, n).Select(i => (ulong)(i * 2)).ToArray();
        var rnd = new Random(n);
        for (int t = 0; t < 200; t++)
        {
            ulong a = (ulong)rnd.Next(0, (2 * n) + 3), b = (ulong)rnd.Next(0, (2 * n) + 3);
            var lo = new StreamId(a, 0);
            var hi = new StreamId(b, 0);
            Assert.Equal(all.Where(x => x >= a && x <= b), Ms(log.Range(lo, hi)));
            Assert.Equal(all.Where(x => x >= a && x <= b).Reverse(), Ms(log.ReverseRange(lo, hi)));
            Assert.Equal(all.Where(x => x >= a && x <= b).Take(3), Ms(log.Range(lo, hi, 3)));
            Assert.Equal(all.Where(x => x >= a && x <= b).Reverse().Take(3), Ms(log.ReverseRange(lo, hi, 3)));
        }

        Assert.Equal(all.Reverse(), Ms(log.ReverseRange(StreamId.Zero, StreamId.Max)));
    }

    [Fact]
    public void Removing_entries_keeps_order_and_drops_empty_chunks()
    {
        var log = Build(250);
        for (ulong i = 101; i <= 200; i++) Assert.True(log.Remove(new StreamId(i, 0)));
        Assert.False(log.Remove(new StreamId(150, 0)));
        Assert.Equal(150, log.Count);
        Assert.Equal(2, log.ChunkCount);
        Assert.Equal(Enumerable.Range(1, 100).Concat(Enumerable.Range(201, 50)).Select(i => (ulong)i), Ms(log.All()));
        Assert.Null(log.Find(new StreamId(150, 0)));
        Assert.NotNull(log.Find(new StreamId(201, 0)));
    }

    [Fact]
    public void Exact_trim_by_count_and_by_id()
    {
        var log = Build(250);
        Assert.Equal(130, log.TrimFront((_, n) => log.Count - n >= 120, approximate: false, limit: 0));
        Assert.Equal(120, log.Count);
        Assert.Equal(131UL, log.First!.Id.Ms);
        var minId = new StreamId(200, 0);
        Assert.Equal(69, log.TrimFront((e, _) => e.Id < minId, approximate: false, limit: 0));
        Assert.Equal(200UL, log.First!.Id.Ms);
    }

    [Fact]
    public void Ids_increment_and_decrement_across_the_sequence_boundary()
    {
        Assert.True(new StreamId(1, ulong.MaxValue).TryIncrement(out var next));
        Assert.Equal(new StreamId(2, 0), next);
        Assert.True(next.TryDecrement(out var prev));
        Assert.Equal(new StreamId(1, ulong.MaxValue), prev);
        Assert.False(StreamId.Max.TryIncrement(out _));
        Assert.False(StreamId.Zero.TryDecrement(out _));
        Assert.True(StreamId.TryParse("5-*"u8, 0, out var auto, allowAutoSeq: true, out bool seqGiven));
        Assert.False(seqGiven);
        Assert.Equal(5UL, auto.Ms);
        Assert.False(StreamId.TryParse("18446744073709551616-0"u8, 0, out _, allowAutoSeq: false, out _));
        Assert.False(StreamId.TryParse("-1"u8, 0, out _, allowAutoSeq: false, out _));
        Assert.Equal("7-3", new StreamId(7, 3).ToString());
    }
}
