using System.Runtime.CompilerServices;

namespace RedisClone.Storage;

/// <summary>
/// Content equality for byte[] keys, plus an alternate comparer for <see cref="ReadOnlySpan{T}"/> so a
/// lookup can probe the dictionary straight from a slice of the network buffer without allocating a
/// key array (<c>Dictionary.GetAlternateLookup</c>, .NET 9+).
/// <para>
/// <see cref="HashCode.AddBytes"/> is seeded randomly per process, which is our defence against hash
/// flooding (Redis uses SipHash with a random key for the same reason): an attacker cannot precompute
/// thousands of keys that collide into one bucket.
/// </para>
/// </summary>
public sealed class ByteArrayComparer : IEqualityComparer<byte[]>, IAlternateEqualityComparer<ReadOnlySpan<byte>, byte[]>
{
    public static readonly ByteArrayComparer Instance = new();

    private ByteArrayComparer() { }

    public bool Equals(byte[]? x, byte[]? y) =>
        ReferenceEquals(x, y) || (x is not null && y is not null && x.AsSpan().SequenceEqual(y));

    public int GetHashCode(byte[] obj) => Hash(obj);

    public bool Equals(ReadOnlySpan<byte> alternate, byte[] other) => alternate.SequenceEqual(other);

    public int GetHashCode(ReadOnlySpan<byte> alternate) => Hash(alternate);

    public byte[] Create(ReadOnlySpan<byte> alternate) => alternate.ToArray();

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int Hash(ReadOnlySpan<byte> data)
    {
        var h = new HashCode();
        h.AddBytes(data);
        return h.ToHashCode();
    }
}

/// <summary>Byte-wise ordering (memcmp), as Redis orders names in its radix trees.</summary>
public sealed class ByteArrayOrdinalComparer : IComparer<byte[]>
{
    public static readonly ByteArrayOrdinalComparer Instance = new();

    private ByteArrayOrdinalComparer() { }

    public int Compare(byte[]? x, byte[]? y) => x.AsSpan().SequenceCompareTo(y);
}
