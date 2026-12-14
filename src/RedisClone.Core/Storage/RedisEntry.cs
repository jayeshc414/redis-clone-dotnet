namespace RedisClone.Storage;

/// <summary>
/// One key in the keyspace. A class rather than a struct dictionary value so the expiry index can
/// point at it and so the value can be swapped without re-hashing the key.
/// </summary>
public sealed class RedisEntry
{
    public const long NoExpiry = -1;

    public RedisEntry(byte[] key, RedisObject value)
        : this(key, value, KeyTable.HashKey(key))
    {
    }

    internal RedisEntry(byte[] key, RedisObject value, int hash)
    {
        Key = key;
        Value = value;
        Hash = hash;
    }

    /// <summary>Cached hash, so rehashing never recomputes it.</summary>
    internal int Hash { get; }

    /// <summary>Intrusive bucket chain: no separate node allocation per key.</summary>
    internal RedisEntry? Next;

    internal ref RedisEntry? NextRef => ref Next;

    public byte[] Key { get; }

    public RedisObject Value { get; set; }

    /// <summary>Absolute expiry in Unix milliseconds, or <see cref="NoExpiry"/>.</summary>
    public long ExpiresAt { get; internal set; } = NoExpiry;

    /// <summary>Position in <see cref="ExpiryIndex"/>, -1 if the key has no TTL.</summary>
    internal int ExpirySlot { get; set; } = -1;

    public bool HasExpiry => ExpiresAt != NoExpiry;

    public bool IsExpired(long nowMs) => ExpiresAt != NoExpiry && ExpiresAt <= nowMs;
}
