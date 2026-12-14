using System.Buffers;
using System.Runtime.CompilerServices;

namespace RedisClone.Buffers;

/// <summary>
/// A growable <see cref="IBufferWriter{T}"/> backed by <see cref="ArrayPool{T}"/>.
/// Unlike <see cref="ArrayBufferWriter{T}"/> it returns its array to the pool, and <see cref="Reset"/>
/// shrinks back to a small buffer when a single burst (say a huge LRANGE) inflated it, so one large
/// reply does not pin megabytes per idle connection forever.
/// </summary>
public sealed class PooledBufferWriter : IBufferWriter<byte>, IDisposable
{
    private const int MinimumGrowth = 256;
    private readonly int _initialCapacity;
    private readonly int _retainLimit;
    private byte[] _buffer;
    private int _written;

    public PooledBufferWriter(int initialCapacity = 4096, int retainLimit = 1024 * 1024)
    {
        _initialCapacity = initialCapacity;
        _retainLimit = retainLimit;
        _buffer = ArrayPool<byte>.Shared.Rent(initialCapacity);
    }

    public int WrittenCount => _written;
    public ReadOnlySpan<byte> WrittenSpan => _buffer.AsSpan(0, _written);
    public ReadOnlyMemory<byte> WrittenMemory => _buffer.AsMemory(0, _written);
    public int Capacity => _buffer.Length;

    public void Advance(int count)
    {
        if ((uint)count > (uint)(_buffer.Length - _written)) ThrowAdvancedTooFar();
        _written += count;
    }

    public Memory<byte> GetMemory(int sizeHint = 0)
    {
        EnsureCapacity(sizeHint);
        return _buffer.AsMemory(_written);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Span<byte> GetSpan(int sizeHint = 0)
    {
        EnsureCapacity(sizeHint);
        return _buffer.AsSpan(_written);
    }

    public void Write(ReadOnlySpan<byte> data)
    {
        data.CopyTo(GetSpan(data.Length));
        _written += data.Length;
    }

    /// <summary>Forget written data; release an oversized buffer back to the pool.</summary>
    public void Reset()
    {
        _written = 0;
        if (_buffer.Length > _retainLimit)
        {
            ArrayPool<byte>.Shared.Return(_buffer);
            _buffer = ArrayPool<byte>.Shared.Rent(_initialCapacity);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void EnsureCapacity(int sizeHint)
    {
        if (sizeHint < 1) sizeHint = 1;
        if (_buffer.Length - _written < sizeHint) Grow(sizeHint);
    }

    private void Grow(int sizeHint)
    {
        int needed = checked(_written + Math.Max(sizeHint, MinimumGrowth));
        int newSize = Math.Max(needed, _buffer.Length * 2);
        if ((uint)newSize > (uint)Array.MaxLength) newSize = Math.Max(needed, Array.MaxLength);
        var next = ArrayPool<byte>.Shared.Rent(newSize);
        _buffer.AsSpan(0, _written).CopyTo(next);
        ArrayPool<byte>.Shared.Return(_buffer);
        _buffer = next;
    }

    public void Dispose()
    {
        var b = _buffer;
        _buffer = [];
        _written = 0;
        if (b.Length > 0) ArrayPool<byte>.Shared.Return(b);
    }

    private static void ThrowAdvancedTooFar() => throw new InvalidOperationException("Cannot advance past the end of the buffer.");
}
