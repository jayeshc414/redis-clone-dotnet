using System.Numerics;
using System.Runtime.CompilerServices;

namespace RedisClone.Storage;

/// <summary>
/// The keyspace hash table: separate chaining with <b>incremental rehashing</b>, modelled on Redis'
/// <c>dict.c</c>.
/// <para>
/// Why not <see cref="Dictionary{TKey,TValue}"/>?
/// <list type="number">
/// <item>Resize pauses. Growing a 10M-entry Dictionary rehashes everything in one call (hundreds of ms on
/// the single command thread) and allocates a huge array on the LOH. Here a resize allocates the new
/// table and then moves a few buckets per operation (plus 1 ms per server tick when idle).</item>
/// <item>SCAN. Redis guarantees that every key present for the whole scan is returned, even across
/// resizes. That needs the reverse-binary cursor over power-of-two bucket arrays, which a Dictionary's
/// internals do not expose.</item>
/// <item>Random sampling (RANDOMKEY, eviction), which a Dictionary cannot do in O(1).</item>
/// </list>
/// </para>
/// </summary>
public sealed class KeyTable
{
    private const int InitialSize = 4;
    private const int EmptyVisitsPerStep = 10;

    private RedisEntry?[] _t0 = [];
    private RedisEntry?[] _t1 = [];
    private int _used0;
    private int _used1;
    private long _rehashIndex = -1;

    public int Count => _used0 + _used1;

    public bool IsRehashing => _rehashIndex != -1;

    /// <summary>Total buckets (both tables), for INFO/debugging.</summary>
    public int BucketCount => _t0.Length + _t1.Length;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static int HashKey(ReadOnlySpan<byte> key) => ByteArrayComparer.Instance.GetHashCode(key);

    public RedisEntry? Find(ReadOnlySpan<byte> key)
    {
        if (Count == 0) return null;
        if (IsRehashing) RehashStep(1);
        int hash = HashKey(key);
        var e = FindIn(_t0, key, hash);
        if (e is null && IsRehashing) e = FindIn(_t1, key, hash);
        return e;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static RedisEntry? FindIn(RedisEntry?[] table, ReadOnlySpan<byte> key, int hash)
    {
        if (table.Length == 0) return null;
        for (var e = table[hash & (table.Length - 1)]; e is not null; e = e.Next)
        {
            if (e.Hash == hash && key.SequenceEqual(e.Key)) return e;
        }

        return null;
    }

    /// <summary>Adds a new entry. The caller guarantees the key is not present.</summary>
    public void Add(RedisEntry entry)
    {
        if (IsRehashing) RehashStep(1);
        ExpandIfNeeded();
        // While rehashing, new keys go to the new table so the old one only ever shrinks.
        if (IsRehashing)
        {
            Link(_t1, entry);
            _used1++;
        }
        else
        {
            Link(_t0, entry);
            _used0++;
        }
    }

    private static void Link(RedisEntry?[] table, RedisEntry entry)
    {
        ref var head = ref table[entry.Hash & (table.Length - 1)];
        entry.Next = head;
        head = entry;
    }

    public RedisEntry? Remove(ReadOnlySpan<byte> key)
    {
        if (Count == 0) return null;
        if (IsRehashing) RehashStep(1);
        int hash = HashKey(key);
        var e = Unlink(_t0, key, hash);
        if (e is not null)
        {
            _used0--;
        }
        else if (IsRehashing && (e = Unlink(_t1, key, hash)) is not null)
        {
            _used1--;
        }

        if (e is not null) ShrinkIfNeeded();
        return e;
    }

    private static RedisEntry? Unlink(RedisEntry?[] table, ReadOnlySpan<byte> key, int hash)
    {
        if (table.Length == 0) return null;
        ref var link = ref table[hash & (table.Length - 1)];
        while (link is not null)
        {
            var e = link;
            if (e.Hash == hash && key.SequenceEqual(e.Key))
            {
                link = e.Next;
                e.Next = null;
                return e;
            }

            link = ref e.NextRef;
        }

        return null;
    }

    public void Clear()
    {
        _t0 = [];
        _t1 = [];
        _used0 = _used1 = 0;
        _rehashIndex = -1;
    }

    private void ExpandIfNeeded()
    {
        if (IsRehashing) return;
        if (_t0.Length == 0)
        {
            _t0 = new RedisEntry?[InitialSize];
            return;
        }

        if (_used0 >= _t0.Length) StartRehash(_t0.Length * 2); // load factor 1, like Redis
    }

    private void ShrinkIfNeeded()
    {
        if (IsRehashing || _t0.Length <= InitialSize) return;
        if (_used0 * 8 < _t0.Length) StartRehash(Math.Max(InitialSize, (int)BitOperations.RoundUpToPowerOf2((uint)Math.Max(_used0, 1))));
    }

    private void StartRehash(int newSize)
    {
        _t1 = new RedisEntry?[newSize];
        _used1 = 0;
        _rehashIndex = 0;
    }

    /// <summary>
    /// Moves up to <paramref name="buckets"/> non-empty buckets to the new table. Gives up after visiting
    /// 10x as many empty buckets so a sparse table cannot make one call slow. Returns true if more work
    /// remains.
    /// </summary>
    public bool RehashStep(int buckets)
    {
        if (!IsRehashing) return false;
        int emptyVisits = buckets * EmptyVisitsPerStep;
        while (buckets-- > 0 && _used0 != 0)
        {
            while (_t0[_rehashIndex] is null)
            {
                _rehashIndex++;
                if (--emptyVisits == 0) return true;
            }

            var e = _t0[_rehashIndex];
            while (e is not null)
            {
                var next = e.Next;
                Link(_t1, e);
                _used0--;
                _used1++;
                e = next;
            }

            _t0[_rehashIndex] = null;
            _rehashIndex++;
        }

        if (_used0 == 0)
        {
            _t0 = _t1;
            _used0 = _used1;
            _t1 = [];
            _used1 = 0;
            _rehashIndex = -1;
            // Deletions that happened mid-rehash could not trigger a shrink; re-check now.
            ShrinkIfNeeded();
            return false;
        }

        return true;
    }

    /// <summary>Rehash in 100-bucket steps until the time budget is spent (called from the server tick).</summary>
    public void RehashFor(TimeSpan budget)
    {
        if (!IsRehashing) ShrinkIfNeeded(); // like Redis' cron-driven tryResizeHashTables
        if (!IsRehashing) return;
        long deadline = Environment.TickCount64 + (long)budget.TotalMilliseconds;
        while (RehashStep(100) && Environment.TickCount64 < deadline) { }
    }

    /// <summary>
    /// One SCAN step using Redis' reverse-binary cursor. Incrementing the cursor from the high bit means
    /// that when the table doubles, bucket i splits into i and i+size, both "after" i in cursor order,
    /// so no bucket is visited twice for growth and none is skipped. Returns the next cursor, 0 when done.
    /// </summary>
    public ulong Scan(ulong cursor, Action<RedisEntry> visit)
    {
        if (Count == 0) return 0;
        ulong v = cursor;
        if (!IsRehashing)
        {
            ulong m0 = (ulong)_t0.Length - 1;
            VisitBucket(_t0, v & m0, visit);
            v |= ~m0;
            v = ReverseBits(ReverseBits(v) + 1);
            return v;
        }

        // During a rehash: visit the bucket in the small table, then every bucket of the large table
        // that it expands into.
        var small = _t0;
        var large = _t1;
        if (small.Length > large.Length) (small, large) = (large, small);
        ulong ms = (ulong)small.Length - 1;
        ulong ml = (ulong)large.Length - 1;
        VisitBucket(small, v & ms, visit);
        do
        {
            VisitBucket(large, v & ml, visit);
            v |= ~ml;
            v = ReverseBits(ReverseBits(v) + 1);
        }
        while ((v & (ms ^ ml)) != 0);

        return v;
    }

    private static void VisitBucket(RedisEntry?[] table, ulong index, Action<RedisEntry> visit)
    {
        if (table.Length == 0) return;
        for (var e = table[(int)index]; e is not null; e = e.Next) visit(e);
    }

    private static ulong ReverseBits(ulong v)
    {
        // Swap progressively larger groups; the JIT turns this into a handful of shifts and masks.
        v = ((v >> 1) & 0x5555555555555555UL) | ((v & 0x5555555555555555UL) << 1);
        v = ((v >> 2) & 0x3333333333333333UL) | ((v & 0x3333333333333333UL) << 2);
        v = ((v >> 4) & 0x0F0F0F0F0F0F0F0FUL) | ((v & 0x0F0F0F0F0F0F0F0FUL) << 4);
        return System.Buffers.Binary.BinaryPrimitives.ReverseEndianness(v);
    }

    /// <summary>A random entry: random non-empty bucket, then a random element of its chain.</summary>
    public RedisEntry? GetRandom(Random random)
    {
        if (Count == 0) return null;
        if (IsRehashing) RehashStep(1);
        RedisEntry? head;
        do
        {
            if (IsRehashing)
            {
                // Buckets below the rehash index in t0 are empty, skip them.
                long span = _t0.Length + (long)_t1.Length - _rehashIndex;
                long i = _rehashIndex + random.NextInt64(span);
                head = i >= _t0.Length ? _t1[i - _t0.Length] : _t0[i];
            }
            else
            {
                head = _t0[random.Next(_t0.Length)];
            }
        }
        while (head is null);

        int len = 0;
        for (var e = head; e is not null; e = e.Next) len++;
        int pick = random.Next(len);
        var r = head;
        while (pick-- > 0) r = r!.Next;
        return r;
    }

    /// <summary>Calls <paramref name="visit"/> for every entry: a tight loop with no iterator state machine.</summary>
    public void ForEach<TState>(ref TState state, EntryVisitor<TState> visit)
    {
        foreach (var table in (ReadOnlySpan<RedisEntry?[]>)[_t0, _t1])
        {
            for (int i = 0; i < table.Length; i++)
            {
                for (var e = table[i]; e is not null; e = e.Next) visit(ref state, e);
            }
        }
    }

    public delegate void EntryVisitor<TState>(ref TState state, RedisEntry entry);

    /// <summary>Snapshot-safe enumeration (do not mutate while enumerating).</summary>
    public IEnumerable<RedisEntry> Entries()
    {
        foreach (var table in new[] { _t0, _t1 })
        {
            for (int i = 0; i < table.Length; i++)
            {
                for (var e = table[i]; e is not null; e = e.Next) yield return e;
            }
        }
    }
}
