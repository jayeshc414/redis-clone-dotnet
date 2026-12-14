using System.Buffers;

namespace RedisClone.Replication;

/// <summary>
/// A fixed-size ring holding the most recent bytes of the replication stream, addressed by absolute
/// stream offset. A replica that reconnects with "PSYNC replid offset" can resume from here (CONTINUE)
/// as long as the bytes it is missing have not been overwritten; otherwise it needs a full resync.
/// <para>Not thread-safe: the <see cref="ReplicationManager"/> lock guards it.</para>
/// </summary>
public sealed class ReplicationBacklog
{
    private byte[] _ring;
    private long _start; // absolute offset of the oldest byte still held
    private long _end;   // absolute offset just past the newest byte == master_repl_offset

    public ReplicationBacklog(int size, long offset = 0)
    {
        _ring = new byte[size];
        _start = _end = offset;
    }

    public int Size => _ring.Length;

    /// <summary>Total bytes ever produced: Redis' master_repl_offset.</summary>
    public long Offset => _end;

    /// <summary>Redis reports the offset of the first byte held, 1-based.</summary>
    public long FirstByteOffset => _start + 1;

    public long HistoryLength => _end - _start;

    /// <summary>Starts a fresh history at <paramref name="offset"/> (after a full sync from a primary).</summary>
    public void Reset(long offset) => _start = _end = offset;

    public void Append(ReadOnlySpan<byte> data)
    {
        int size = _ring.Length;
        if (data.Length >= size)
        {
            // Only the newest `size` bytes can be kept, but the offset still advances by the full length.
            _end += data.Length - size;
            data = data[^size..];
        }

        int pos = (int)(_end % size);
        int first = Math.Min(data.Length, size - pos);
        data[..first].CopyTo(_ring.AsSpan(pos));
        data[first..].CopyTo(_ring);
        _end += data.Length;
        _start = Math.Max(_start, _end - size);
    }

    public void Append(ReadOnlySequence<byte> data)
    {
        foreach (var segment in data) Append(segment.Span);
    }

    /// <summary>Copies the bytes from absolute offset <paramref name="from"/> up to the end, if still held.</summary>
    public bool TryCopyFrom(long from, out byte[] data)
    {
        data = [];
        if (from < _start || from > _end) return false;
        data = new byte[_end - from];
        int size = _ring.Length;
        int pos = (int)(from % size);
        int first = (int)Math.Min(data.Length, size - pos);
        _ring.AsSpan(pos, first).CopyTo(data);
        _ring.AsSpan(0, data.Length - first).CopyTo(data.AsSpan(first));
        return true;
    }

    /// <summary>Changes the capacity, keeping as much of the newest history as fits.</summary>
    public void Resize(int size)
    {
        if (size == _ring.Length) return;
        long keepFrom = Math.Max(_start, _end - size);
        TryCopyFrom(keepFrom, out var tail);
        _ring = new byte[size];
        _start = _end = keepFrom;
        Append(tail);
    }
}
