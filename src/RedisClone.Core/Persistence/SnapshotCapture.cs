using RedisClone.Server;
using RedisClone.Storage;

namespace RedisClone.Persistence;

/// <summary>
/// A frozen, point-in-time view of the keyspace. Redis gets this for free from fork() and copy-on-write
/// pages; .NET has no fork, so we copy *references* into flat arrays on the executor thread and
/// serialise on a background thread. Element byte[]s are never mutated in place (APPEND, SETRANGE,
/// HSET all store new arrays), so sharing them is safe. The pause is O(keys + collection elements),
/// with no value bytes copied; strings, the common case, cost one 32-byte struct each.
/// </summary>
public sealed class SnapshotCapture
{
    public List<CapturedEntry>[] Databases { get; }

    public long CapturedAtMs { get; }

    public long KeyCount { get; private set; }

    private SnapshotCapture(int databases, long now)
    {
        Databases = new List<CapturedEntry>[databases];
        CapturedAtMs = now;
    }

    /// <summary>Captures every shard. The caller must have exclusive access (executor thread / all shards paused).</summary>
    public static SnapshotCapture Take(IReadOnlyList<Shard> shards, int databases, long nowMs)
    {
        var cap = new SnapshotCapture(databases, nowMs);
        for (int db = 0; db < databases; db++)
        {
            int total = 0;
            foreach (var shard in shards) total += shard.Databases[db].Count;
            var state = (List: new List<CapturedEntry>(total), Now: nowMs);
            foreach (var shard in shards) shard.Databases[db].Keys.ForEach(ref state, Visit);
            cap.Databases[db] = state.List;
            cap.KeyCount += state.List.Count;
        }

        return cap;
    }

    private static void Visit(ref (List<CapturedEntry> List, long Now) state, RedisEntry e)
    {
        if (e.IsExpired(state.Now)) return; // Redis does not save already-expired keys
        state.List.Add(CapturedEntry.From(e));
    }
}

/// <summary>
/// One key's value, flattened so the live data structure no longer references it. <see cref="Value"/> is
/// byte[] (string), null (integer string, in <see cref="Integer"/>), byte[][] (list/set),
/// KeyValuePair[] (hash), (member, score)[] (sorted set, in rank order) or a RedisStream copy.
/// </summary>
public readonly struct CapturedEntry
{
    public byte[] Key { get; init; }
    public long ExpiresAt { get; init; }
    public long Integer { get; init; }
    public object? Value { get; init; }
    public RedisType Type { get; init; }

    public static CapturedEntry From(RedisEntry e)
    {
        long exp = e.HasExpiry ? e.ExpiresAt : 0;
        switch (e.Value)
        {
            case RedisString s:
                return s.IsInteger
                    ? new CapturedEntry { Key = e.Key, ExpiresAt = exp, Type = RedisType.String, Integer = s.Integer }
                    : new CapturedEntry { Key = e.Key, ExpiresAt = exp, Type = RedisType.String, Value = s.GetBytes() };
            case RedisList l:
            {
                var items = new byte[l.Items.Count][];
                for (int i = 0; i < items.Length; i++) items[i] = l.Items[i];
                return new CapturedEntry { Key = e.Key, ExpiresAt = exp, Type = RedisType.List, Value = items };
            }

            case RedisHash h:
                return new CapturedEntry { Key = e.Key, ExpiresAt = exp, Type = RedisType.Hash, Value = h.Fields.ToArray() };
            case RedisSet set:
                return new CapturedEntry { Key = e.Key, ExpiresAt = exp, Type = RedisType.Set, Value = set.Members.ToArray() };
            case RedisSortedSet z:
            {
                var arr = new (byte[], double)[z.Count];
                int i = 0;
                for (var n = z.List.First; n is not null; n = n.Next) arr[i++] = (n.Member, n.Score);
                return new CapturedEntry { Key = e.Key, ExpiresAt = exp, Type = RedisType.SortedSet, Value = arr };
            }

            case RedisStream stream:
                // Entries are immutable and shared; group state is copied.
                return new CapturedEntry { Key = e.Key, ExpiresAt = exp, Type = RedisType.Stream, Value = stream.Clone() };

            default:
                throw new InvalidOperationException($"cannot persist {e.Value.GetType().Name}");
        }
    }
}
