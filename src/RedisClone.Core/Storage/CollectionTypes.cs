using RedisClone.DataStructures;

namespace RedisClone.Storage;

public sealed class RedisList : RedisObject
{
    public Deque<byte[]> Items { get; } = new();

    public override RedisType Type => RedisType.List;

    public override string Encoding => "quicklist";

    public override RedisObject Clone()
    {
        var c = new RedisList();
        for (int i = 0; i < Items.Count; i++) c.Items.PushBack(Items[i]); // element arrays are immutable
        return c;
    }
}

public sealed class RedisHash : RedisObject
{
    public RedisHash()
    {
        Fields = new Dictionary<byte[], byte[]>(ByteArrayComparer.Instance);
        Lookup = Fields.GetAlternateLookup<ReadOnlySpan<byte>>();
    }

    public Dictionary<byte[], byte[]> Fields { get; }

    /// <summary>Span-keyed view: HGET probes with the network bytes, no key allocation.</summary>
    public Dictionary<byte[], byte[]>.AlternateLookup<ReadOnlySpan<byte>> Lookup { get; }

    public override RedisType Type => RedisType.Hash;

    public override string Encoding => Fields.Count <= 128 ? "listpack" : "hashtable";

    public override RedisObject Clone()
    {
        var c = new RedisHash();
        foreach (var kv in Fields) c.Fields[kv.Key] = kv.Value;
        return c;
    }
}

public sealed class RedisSet : RedisObject
{
    public RedisSet() => Members = new DataStructures.IndexedSet();

    public RedisSet(int capacity) => Members = new DataStructures.IndexedSet(capacity);

    /// <summary>Dense, randomly indexable members (SPOP/SRANDMEMBER in O(1)).</summary>
    public DataStructures.IndexedSet Members { get; }

    /// <summary>Span-keyed membership: SISMEMBER/SREM probe with the network bytes, no allocation.</summary>
    public DataStructures.IndexedSet Lookup => Members;

    public override RedisType Type => RedisType.Set;

    public override string Encoding => Members.Count <= 128 ? "listpack" : "hashtable";

    public override RedisObject Clone()
    {
        var c = new RedisSet(Members.Count);
        foreach (var m in Members) c.Members.Add(m);
        return c;
    }
}

/// <summary>
/// Sorted set = dictionary (member → score, O(1) ZSCORE) + skip list (ordered by score, O(log n)
/// rank/range). Two indexes over the same members, exactly like Redis' zset encoding.
/// </summary>
public sealed class RedisSortedSet : RedisObject
{
    public RedisSortedSet()
    {
        Scores = new Dictionary<byte[], double>(ByteArrayComparer.Instance);
        Lookup = Scores.GetAlternateLookup<ReadOnlySpan<byte>>();
    }

    public Dictionary<byte[], double> Scores { get; }

    public Dictionary<byte[], double>.AlternateLookup<ReadOnlySpan<byte>> Lookup { get; }

    public SkipList List { get; } = new();

    public int Count => Scores.Count;

    public override RedisType Type => RedisType.SortedSet;

    public override string Encoding => "skiplist";

    /// <summary>Adds or updates; returns true if the member was new.</summary>
    public bool Set(ReadOnlySpan<byte> member, double score)
    {
        if (Lookup.TryGetValue(member, out double current))
        {
            if (current != score)
            {
                // Reuse the stored key array so dictionary and skip list share one copy.
                Lookup.TryGetValue(member, out byte[]? stored, out _);
                List.UpdateScore(current, stored!, score);
                Scores[stored!] = score;
            }

            return false;
        }

        var key = member.ToArray();
        Scores[key] = score;
        List.Insert(score, key);
        return true;
    }

    public bool Remove(ReadOnlySpan<byte> member)
    {
        if (!Lookup.Remove(member, out var key, out double score)) return false;
        List.Delete(score, key);
        return true;
    }

    public override RedisObject Clone()
    {
        var c = new RedisSortedSet();
        for (var n = List.First; n is not null; n = n.Next) c.Set(n.Member, n.Score);
        return c;
    }
}
