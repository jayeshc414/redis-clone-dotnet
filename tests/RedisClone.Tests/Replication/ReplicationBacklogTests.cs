using System.Text;
using RedisClone.Replication;

namespace RedisClone.Tests.Replication;

public class ReplicationBacklogTests
{
    private static byte[] B(string s) => Encoding.ASCII.GetBytes(s);

    [Fact]
    public void Copies_from_any_held_offset()
    {
        var b = new ReplicationBacklog(16);
        b.Append(B("hello "));
        b.Append(B("world"));
        Assert.Equal(11, b.Offset);
        Assert.True(b.TryCopyFrom(6, out var tail));
        Assert.Equal("world", Encoding.ASCII.GetString(tail));
        Assert.True(b.TryCopyFrom(11, out var none));
        Assert.Empty(none);
        Assert.False(b.TryCopyFrom(12, out _)); // in the future
    }

    [Fact]
    public void Wraps_and_forgets_the_oldest_bytes()
    {
        var b = new ReplicationBacklog(8);
        b.Append(B("abcdef"));
        b.Append(B("ghij")); // ring now holds "cdefghij"
        Assert.Equal(10, b.Offset);
        Assert.Equal(3, b.FirstByteOffset);
        Assert.Equal(8, b.HistoryLength);
        Assert.False(b.TryCopyFrom(1, out _)); // overwritten: a replica this far behind needs a full sync
        Assert.True(b.TryCopyFrom(2, out var data));
        Assert.Equal("cdefghij", Encoding.ASCII.GetString(data));
    }

    [Fact]
    public void Chunk_larger_than_ring_keeps_the_newest_bytes_and_full_offset()
    {
        var b = new ReplicationBacklog(4);
        b.Append(B("x"));
        b.Append(B("0123456789"));
        Assert.Equal(11, b.Offset);
        Assert.True(b.TryCopyFrom(7, out var data));
        Assert.Equal("6789", Encoding.ASCII.GetString(data));
        Assert.False(b.TryCopyFrom(6, out _));
    }

    [Fact]
    public void Reset_starts_history_at_the_primary_offset()
    {
        var b = new ReplicationBacklog(8);
        b.Append(B("junk"));
        b.Reset(1000);
        Assert.Equal(1000, b.Offset);
        Assert.Equal(0, b.HistoryLength);
        b.Append(B("ab"));
        Assert.True(b.TryCopyFrom(1000, out var data));
        Assert.Equal("ab", Encoding.ASCII.GetString(data));
    }

    [Fact]
    public void Resize_keeps_newest_history()
    {
        var b = new ReplicationBacklog(8);
        b.Append(B("abcdefgh"));
        b.Resize(4);
        Assert.Equal(8, b.Offset);
        Assert.True(b.TryCopyFrom(4, out var data));
        Assert.Equal("efgh", Encoding.ASCII.GetString(data));
        b.Resize(16);
        b.Append(B("ijkl"));
        Assert.True(b.TryCopyFrom(4, out data));
        Assert.Equal("efghijkl", Encoding.ASCII.GetString(data));
    }
}
