namespace RedisClone.Storage;

public delegate void KeyTouchedHandler(Database db, ReadOnlySpan<byte> key);

/// <summary>How lookups treat keys whose TTL has passed.</summary>
public enum ExpiryPolicy : byte
{
    /// <summary>Primary: delete on access (lazy expiry) and propagate DEL.</summary>
    Active,
    /// <summary>Replica serving a read: report the key as missing but leave it; only the primary's DEL removes it.</summary>
    Passive,
    /// <summary>Replica applying the primary's stream: the key exists until the primary says otherwise.</summary>
    Ignore,
}

/// <summary>
/// One logical database (SELECT n). Not thread-safe by design: exactly one executor thread owns it,
/// which is what lets every operation run without locks.
/// </summary>
public sealed class Database
{
    private readonly KeyTable _keys = new();
    private readonly ExpiryIndex _expiring = new();

    public Database(int index) => Index = index;

    public int Index { get; }

    public int Count => _keys.Count;

    public int ExpiringCount => _expiring.Count;

    public KeyTable Keys => _keys;

    /// <summary>Raised after a key is modified or deleted (WATCH). Null when nothing is watched.</summary>
    public KeyTouchedHandler? KeyTouched { get; set; }

    /// <summary>Raised when expiry (lazy or active) deletes a key, so it can be propagated as DEL.</summary>
    public Action<Database, byte[]>? KeyExpired { get; set; }

    public long ExpiredKeys { get; private set; }

    /// <summary>Set per command by the shard: replicas never expire keys on their own (see <see cref="ExpiryPolicy"/>).</summary>
    public ExpiryPolicy Expiry { get; set; }

    /// <summary>
    /// Lookup with lazy expiry: an expired key is deleted the moment anyone touches it, so reads never
    /// see stale data even if active expiry has not caught up yet.
    /// </summary>
    public RedisEntry? Get(ReadOnlySpan<byte> key, long nowMs)
    {
        var e = _keys.Find(key);
        if (e is null) return null;
        if (e.IsExpired(nowMs))
        {
            switch (Expiry)
            {
                case ExpiryPolicy.Ignore: return e;
                case ExpiryPolicy.Passive: return null;
            }

            DeleteExpired(e);
            return null;
        }

        return e;
    }

    /// <summary>Lookup that does not expire (persistence, debugging).</summary>
    public RedisEntry? Peek(ReadOnlySpan<byte> key) => _keys.Find(key);

    /// <summary>Sets the value for a key, keeping the existing TTL only if <paramref name="keepTtl"/>.</summary>
    public RedisEntry Set(ReadOnlySpan<byte> key, RedisObject value, long nowMs, bool keepTtl = false)
    {
        var e = Get(key, nowMs);
        if (e is null)
        {
            e = new RedisEntry(key.ToArray(), value);
            _keys.Add(e);
        }
        else
        {
            e.Value = value;
            if (!keepTtl) ClearExpiry(e);
        }

        return e;
    }

    /// <summary>Adds a key known not to exist (e.g. the caller just checked); takes ownership of <paramref name="key"/>.</summary>
    public RedisEntry Add(byte[] key, RedisObject value)
    {
        var e = new RedisEntry(key, value);
        _keys.Add(e);
        return e;
    }

    public bool Remove(ReadOnlySpan<byte> key, long nowMs)
    {
        var e = _keys.Find(key);
        if (e is null) return false;
        bool wasLive = Expiry == ExpiryPolicy.Ignore || !e.IsExpired(nowMs);
        RemoveEntry(e);
        if (!wasLive)
        {
            ExpiredKeys++;
            KeyExpired?.Invoke(this, e.Key);
        }

        return wasLive;
    }

    private void RemoveEntry(RedisEntry e)
    {
        _keys.Remove(e.Key);
        _expiring.Remove(e);
    }

    public void SetExpiry(RedisEntry e, long expiresAtMs)
    {
        e.ExpiresAt = expiresAtMs;
        _expiring.Add(e);
    }

    public void ClearExpiry(RedisEntry e)
    {
        if (!e.HasExpiry) return;
        e.ExpiresAt = RedisEntry.NoExpiry;
        _expiring.Remove(e);
    }

    /// <summary>Set by the shard's blocking registry: a key that clients wait on (BLPOP...) was modified.</summary>
    public KeyTouchedHandler? KeyReady { get; set; }

    public void Touch(ReadOnlySpan<byte> key)
    {
        KeyTouched?.Invoke(this, key);
        KeyReady?.Invoke(this, key);
    }

    private void DeleteExpired(RedisEntry e)
    {
        RemoveEntry(e);
        ExpiredKeys++;
        KeyExpired?.Invoke(this, e.Key);
        KeyTouched?.Invoke(this, e.Key);
    }

    /// <summary>
    /// Redis' adaptive active-expiry algorithm: sample 20 keys with a TTL, delete the expired ones and
    /// repeat while more than 25% of the sample was expired (memory is probably full of dead keys) and
    /// the time budget allows. Memory held by keys nobody reads is reclaimed without ever scanning the
    /// whole keyspace.
    /// </summary>
    /// <returns>The number of keys deleted.</returns>
    public int ActiveExpireCycle(long nowMs, Random random, TimeSpan budget)
    {
        const int SampleSize = 20;
        const int RepeatThresholdPercent = 25;
        long deadline = Environment.TickCount64 + Math.Max(1, (long)budget.TotalMilliseconds);
        int deleted = 0;
        int iterations = 0;
        while (_expiring.Count > 0)
        {
            int sample = Math.Min(SampleSize, _expiring.Count);
            int expiredInSample = 0;
            for (int i = 0; i < sample && _expiring.Count > 0; i++)
            {
                var e = _expiring[random.Next(_expiring.Count)];
                if (e.IsExpired(nowMs))
                {
                    DeleteExpired(e);
                    expiredInSample++;
                }
            }

            deleted += expiredInSample;
            // Check the clock every 16 rounds only; reading it is not free.
            if ((++iterations & 15) == 0 && Environment.TickCount64 >= deadline) break;
            if (expiredInSample * 100 <= sample * RepeatThresholdPercent) break;
        }

        return deleted;
    }

    public void Clear()
    {
        _keys.Clear();
        _expiring.Clear();
    }

    /// <summary>Random live key for RANDOMKEY.</summary>
    public RedisEntry? GetRandom(long nowMs, Random random)
    {
        // A few tries: the random pick may be expired (and gets reaped by the lookup).
        for (int i = 0; i < 100 && _keys.Count > 0; i++)
        {
            var e = _keys.GetRandom(random)!;
            if (!e.IsExpired(nowMs)) return e;
            DeleteExpired(e);
        }

        return null;
    }

    /// <summary>Snapshot of live entries for KEYS / persistence. O(n) by nature.</summary>
    public List<RedisEntry> LiveEntries(long nowMs)
    {
        var list = new List<RedisEntry>(_keys.Count);
        foreach (var e in _keys.Entries())
        {
            if (!e.IsExpired(nowMs)) list.Add(e);
        }

        return list;
    }
}
