using System.Buffers;

namespace RedisClone.Buffers;

/// <summary>
/// Bump allocator over pooled chunks. Used by the command parser when an argument straddles two
/// pipe segments (or needs unescaping) and therefore cannot be a zero-copy slice of the input.
/// Everything handed out is valid until <see cref="Reset"/>, which happens once per request batch.
/// </summary>
public sealed class ByteArena : IDisposable
{
    private const int ChunkSize = 16 * 1024;
    private readonly List<byte[]> _rented = [];
    private byte[]? _current;
    private int _offset;

    public Memory<byte> Allocate(int length)
    {
        if (length > ChunkSize / 2)
        {
            // Large values get a dedicated rental so they do not waste the shared chunk.
            var big = ArrayPool<byte>.Shared.Rent(length);
            _rented.Add(big);
            return big.AsMemory(0, length);
        }

        if (_current is null || _current.Length - _offset < length)
        {
            _current = ArrayPool<byte>.Shared.Rent(ChunkSize);
            _rented.Add(_current);
            _offset = 0;
        }

        var mem = _current.AsMemory(_offset, length);
        _offset += length;
        return mem;
    }

    public bool IsEmpty => _rented.Count == 0;

    public void Reset()
    {
        if (_rented.Count == 0) return;
        foreach (var a in _rented) ArrayPool<byte>.Shared.Return(a);
        _rented.Clear();
        _current = null;
        _offset = 0;
    }

    public void Dispose() => Reset();
}
