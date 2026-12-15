using System.Buffers.Text;
using System.Globalization;
using System.Text;

namespace RedisClone.Storage;

/// <summary>A stream entry ID: milliseconds and a sequence number, ordered as a pair.</summary>
public readonly record struct StreamId(ulong Ms, ulong Seq) : IComparable<StreamId>
{
    public static readonly StreamId Zero = new(0, 0);
    public static readonly StreamId Max = new(ulong.MaxValue, ulong.MaxValue);

    public bool IsZero => Ms == 0 && Seq == 0;

    public int CompareTo(StreamId other) => Ms != other.Ms ? Ms.CompareTo(other.Ms) : Seq.CompareTo(other.Seq);

    public static bool operator <(StreamId a, StreamId b) => a.CompareTo(b) < 0;

    public static bool operator >(StreamId a, StreamId b) => a.CompareTo(b) > 0;

    public static bool operator <=(StreamId a, StreamId b) => a.CompareTo(b) <= 0;

    public static bool operator >=(StreamId a, StreamId b) => a.CompareTo(b) >= 0;

    /// <summary>The next ID in order; false at the very last one.</summary>
    public bool TryIncrement(out StreamId next)
    {
        if (Seq < ulong.MaxValue) next = new(Ms, Seq + 1);
        else if (Ms < ulong.MaxValue) next = new(Ms + 1, 0);
        else
        {
            next = this;
            return false;
        }

        return true;
    }

    public bool TryDecrement(out StreamId prev)
    {
        if (Seq > 0) prev = new(Ms, Seq - 1);
        else if (Ms > 0) prev = new(Ms - 1, ulong.MaxValue);
        else
        {
            prev = this;
            return false;
        }

        return true;
    }

    public override string ToString() => $"{Ms.ToString(CultureInfo.InvariantCulture)}-{Seq.ToString(CultureInfo.InvariantCulture)}";

    public byte[] ToBytes() => Encoding.ASCII.GetBytes(ToString());

    public int Format(Span<byte> dest)
    {
        Utf8Formatter.TryFormat(Ms, dest, out int a);
        dest[a] = (byte)'-';
        Utf8Formatter.TryFormat(Seq, dest[(a + 1)..], out int b);
        return a + 1 + b;
    }

    /// <summary>
    /// Parses "ms-seq" or "ms" (then <paramref name="missingSeq"/>). With <paramref name="allowAutoSeq"/>,
    /// "ms-*" parses with <paramref name="seqGiven"/> false. "-" and "+" are not handled here.
    /// </summary>
    public static bool TryParse(ReadOnlySpan<byte> s, ulong missingSeq, out StreamId id, bool allowAutoSeq, out bool seqGiven)
    {
        id = default;
        seqGiven = true;
        int dash = s.IndexOf((byte)'-');
        ulong ms;
        if (dash < 0)
        {
            if (!TryUlong(s, out ms)) return false;
            id = new(ms, missingSeq);
            return true;
        }

        if (!TryUlong(s[..dash], out ms)) return false;
        var rest = s[(dash + 1)..];
        if (allowAutoSeq && rest.Length == 1 && rest[0] == '*')
        {
            seqGiven = false;
            id = new(ms, 0);
            return true;
        }

        if (!TryUlong(rest, out ulong seq)) return false;
        id = new(ms, seq);
        return true;
    }

    /// <summary>A plain unsigned decimal, as Redis' string2ull: no sign, no spaces, no overflow.</summary>
    private static bool TryUlong(ReadOnlySpan<byte> s, out ulong value)
    {
        value = 0;
        if (s.Length is 0 or > 20) return false;
        foreach (byte b in s)
        {
            if (b is < (byte)'0' or > (byte)'9') return false;
            ulong d = (ulong)(b - '0');
            if (value > (ulong.MaxValue - d) / 10) return false;
            value = (value * 10) + d;
        }

        return true;
    }
}

/// <summary>One entry. Immutable once added, so snapshots and replies can share it.</summary>
public sealed class StreamEntry(StreamId id, byte[][] fields)
{
    public StreamId Id { get; } = id;

    /// <summary>field, value, field, value...</summary>
    public byte[][] Fields { get; } = fields;
}

/// <summary>
/// The entries of a stream, in ID order. IDs only ever grow on insert, so the log is append-only apart
/// from deletions: a list of chunks of up to <see cref="ChunkSize"/> entries, the same shape as Redis'
/// radix tree of listpacks. Lookups binary-search the chunks by first ID, then the chunk; deleting an
/// entry shifts at most one chunk; trimming drops whole chunks from the front ("~" trims stop at chunk
/// boundaries, as Redis' stop at node boundaries).
/// </summary>
public sealed class StreamLog
{
    public const int ChunkSize = 100;

    private readonly List<List<StreamEntry>> _chunks = [];

    public long Count { get; private set; }

    public int ChunkCount => _chunks.Count;

    public StreamEntry? First => _chunks.Count == 0 ? null : _chunks[0][0];

    public StreamEntry? Last => _chunks.Count == 0 ? null : _chunks[^1][^1];

    /// <summary>Appends an entry whose ID is greater than every existing one.</summary>
    public void Append(StreamEntry e)
    {
        if (_chunks.Count == 0 || _chunks[^1].Count >= ChunkSize) _chunks.Add(new List<StreamEntry>(ChunkSize));
        _chunks[^1].Add(e);
        Count++;
    }

    /// <summary>Position of the first entry with ID ≥ <paramref name="id"/> (chunk, index); chunk == ChunkCount at the end.</summary>
    private (int Chunk, int Index) SeekGe(StreamId id)
    {
        int lo = 0, hi = _chunks.Count - 1, c = _chunks.Count;
        // Last chunk whose last entry is ≥ id: the answer lies in the first such chunk.
        while (lo <= hi)
        {
            int mid = (lo + hi) >>> 1;
            if (_chunks[mid][^1].Id >= id)
            {
                c = mid;
                hi = mid - 1;
            }
            else
            {
                lo = mid + 1;
            }
        }

        if (c == _chunks.Count) return (c, 0);
        var chunk = _chunks[c];
        int l = 0, h = chunk.Count - 1, i = chunk.Count;
        while (l <= h)
        {
            int m = (l + h) >>> 1;
            if (chunk[m].Id >= id)
            {
                i = m;
                h = m - 1;
            }
            else
            {
                l = m + 1;
            }
        }

        return (c, i);
    }

    public StreamEntry? Find(StreamId id)
    {
        var (c, i) = SeekGe(id);
        return c < _chunks.Count && _chunks[c][i].Id == id ? _chunks[c][i] : null;
    }

    /// <summary>Entries with start ≤ ID ≤ end in ascending order, at most <paramref name="count"/> (0 = all).</summary>
    public IEnumerable<StreamEntry> Range(StreamId start, StreamId end, long count = 0)
    {
        if (start > end) yield break;
        var (c, i) = SeekGe(start);
        long n = 0;
        for (; c < _chunks.Count; c++, i = 0)
        {
            var chunk = _chunks[c];
            for (; i < chunk.Count; i++)
            {
                if (chunk[i].Id > end) yield break;
                yield return chunk[i];
                if (++n == count) yield break;
            }
        }
    }

    /// <summary>Entries with start ≤ ID ≤ end in descending order.</summary>
    public IEnumerable<StreamEntry> ReverseRange(StreamId start, StreamId end, long count = 0)
    {
        if (start > end || _chunks.Count == 0) yield break;
        // One step back from the first entry > end is the last entry ≤ end.
        var (c, i) = end.TryIncrement(out var after) ? SeekGe(after) : (_chunks.Count, 0);
        if (i > 0)
        {
            i--;
        }
        else
        {
            if (--c < 0) yield break;
            i = _chunks[c].Count - 1;
        }

        long n = 0;
        while (true)
        {
            var chunk = _chunks[c];
            for (; i >= 0; i--)
            {
                if (chunk[i].Id < start) yield break;
                yield return chunk[i];
                if (++n == count) yield break;
            }

            if (--c < 0) yield break;
            i = _chunks[c].Count - 1;
        }
    }

    public IEnumerable<StreamEntry> All()
    {
        foreach (var chunk in _chunks)
        {
            foreach (var e in chunk) yield return e;
        }
    }

    public bool Remove(StreamId id)
    {
        var (c, i) = SeekGe(id);
        if (c >= _chunks.Count || _chunks[c][i].Id != id) return false;
        _chunks[c].RemoveAt(i);
        if (_chunks[c].Count == 0) _chunks.RemoveAt(c);
        Count--;
        return true;
    }

    /// <summary>
    /// Removes entries from the front while <paramref name="shouldRemove"/> says so. Approximate trims
    /// remove whole chunks only. <paramref name="limit"/> caps the removed entries (0 = no cap).
    /// </summary>
    public long TrimFront(Func<StreamEntry, long, bool> shouldRemove, bool approximate, long limit)
    {
        long removed = 0;
        while (_chunks.Count > 0)
        {
            var chunk = _chunks[0];
            // A whole chunk goes if its last entry would go (entries are ordered, so all of them would).
            if (shouldRemove(chunk[^1], chunk.Count) && (limit == 0 || removed + chunk.Count <= limit))
            {
                _chunks.RemoveAt(0);
                removed += chunk.Count;
                Count -= chunk.Count;
                continue;
            }

            if (approximate) break;
            int k = 0;
            while (k < chunk.Count && shouldRemove(chunk[k], 1) && (limit == 0 || removed + k < limit))
            {
                Count--; // shouldRemove for MAXLEN looks at Count, so keep it current
                k++;
            }

            if (k > 0)
            {
                chunk.RemoveRange(0, k);
                removed += k;
                if (chunk.Count == 0) _chunks.RemoveAt(0);
            }

            break;
        }

        return removed;
    }
}

/// <summary>A delivered but not yet acknowledged entry (Redis' NACK).</summary>
public sealed class PendingEntry(StreamId id, StreamConsumer? owner, long deliveryTime, long deliveryCount)
{
    public StreamId Id { get; } = id;

    public StreamConsumer? Owner { get; set; } = owner;

    public long DeliveryTime { get; set; } = deliveryTime;

    public long DeliveryCount { get; set; } = deliveryCount;
}

public sealed class StreamConsumer(byte[] name, long now)
{
    public byte[] Name { get; } = name;

    /// <summary>Last time the consumer tried to read or claim (XINFO "idle").</summary>
    public long SeenTime { get; set; } = now;

    /// <summary>Last successful read or claim (XINFO "inactive"); -1 = never.</summary>
    public long ActiveTime { get; set; } = -1;

    public SortedSet<StreamId> Pending { get; } = [];
}

public sealed class ConsumerGroup(byte[] name, StreamId lastDelivered, long entriesRead)
{
    public const long InvalidEntriesRead = -1;

    public byte[] Name { get; } = name;

    public StreamId LastDelivered { get; set; } = lastDelivered;

    /// <summary>Logical count of entries read by the group (Redis 7 lag tracking); -1 = unknown.</summary>
    public long EntriesRead { get; set; } = entriesRead;

    public Dictionary<StreamId, PendingEntry> Pending { get; } = [];

    /// <summary>The group's pending IDs in order (Pending is the lookup).</summary>
    public SortedSet<StreamId> PendingOrder { get; } = [];

    private readonly SortedDictionary<byte[], StreamConsumer> _consumers = new(ByteArrayOrdinalComparer.Instance);
    private readonly Dictionary<byte[], StreamConsumer> _byName = new(ByteArrayComparer.Instance);

    /// <summary>Consumers in name order, like Redis' radix tree.</summary>
    public IEnumerable<StreamConsumer> Consumers => _consumers.Values;

    public int ConsumerCount => _consumers.Count;

    /// <summary>Finds a consumer straight from a slice of the request: no key array per XREADGROUP.</summary>
    public StreamConsumer? FindConsumer(ReadOnlySpan<byte> name) =>
        _byName.GetAlternateLookup<ReadOnlySpan<byte>>().TryGetValue(name, out var c) ? c : null;

    public void AddConsumer(StreamConsumer c)
    {
        _consumers[c.Name] = c;
        _byName[c.Name] = c;
    }

    public StreamConsumer? RemoveConsumer(ReadOnlySpan<byte> name)
    {
        var c = FindConsumer(name);
        if (c is null) return null;
        _consumers.Remove(c.Name);
        _byName.Remove(c.Name);
        return c;
    }

    public void AddPending(PendingEntry p)
    {
        Pending[p.Id] = p;
        PendingOrder.Add(p.Id);
        p.Owner?.Pending.Add(p.Id);
    }

    public bool RemovePending(StreamId id)
    {
        if (!Pending.Remove(id, out var p)) return false;
        PendingOrder.Remove(id);
        p.Owner?.Pending.Remove(id);
        return true;
    }
}

/// <summary>A stream: the entry log plus Redis 7's metadata and its consumer groups.</summary>
public sealed class RedisStream : RedisObject
{
    public StreamLog Log { get; } = new();

    /// <summary>The greatest ID ever added (or set by XSETID); new IDs must be greater.</summary>
    public StreamId LastId { get; set; }

    /// <summary>The greatest ID ever removed by XDEL (0-0 if none).</summary>
    public StreamId MaxDeletedId { get; set; }

    /// <summary>Entries ever added, including deleted and trimmed ones.</summary>
    public long EntriesAdded { get; set; }

    /// <summary>Groups by name, in creation order (as XINFO GROUPS lists them).</summary>
    public List<ConsumerGroup> Groups { get; } = [];

    public long Length => Log.Count;

    /// <summary>Redis' recorded first ID: the first entry's, or 0-0 when empty.</summary>
    public StreamId FirstId => Log.First?.Id ?? StreamId.Zero;

    public override RedisType Type => RedisType.Stream;

    public override string Encoding => "stream";

    public ConsumerGroup? FindGroup(ReadOnlySpan<byte> name)
    {
        foreach (var g in Groups)
        {
            if (name.SequenceEqual(g.Name)) return g;
        }

        return null;
    }

    /// <summary>Redis' streamRangeHasTombstones: could an XDEL'd entry lie in [start, end]?</summary>
    public bool RangeHasTombstones(StreamId start, StreamId end)
    {
        if (Length == 0 || MaxDeletedId.IsZero) return false;
        if (FirstId > MaxDeletedId) return false;
        return start <= MaxDeletedId && MaxDeletedId <= end;
    }

    /// <summary>Redis' streamEstimateDistanceFromFirstEverEntry: the logical read counter at <paramref name="id"/>, or -1.</summary>
    public long EstimateEntriesRead(StreamId id)
    {
        if (EntriesAdded == 0) return 0;
        if (Length == 0 && id <= LastId) return EntriesAdded;
        int cmpLast = id.CompareTo(LastId);
        if (cmpLast == 0) return EntriesAdded;
        if (cmpLast > 0) return ConsumerGroup.InvalidEntriesRead;
        int cmpFirst = id.CompareTo(FirstId);
        if (MaxDeletedId.IsZero || MaxDeletedId < FirstId)
        {
            if (cmpFirst < 0) return EntriesAdded - Length;
            if (cmpFirst == 0) return EntriesAdded - Length + 1;
        }

        return ConsumerGroup.InvalidEntriesRead;
    }

    /// <summary>
    /// Whether a group's entries-read counter can be trusted from its position on: it is valid, no XDEL'd
    /// entry can lie ahead of it, and (Redis 8) the group is not behind the first entry, where entries may
    /// have been deleted or trimmed without the counter knowing.
    /// </summary>
    public bool CounterIsExact(ConsumerGroup g, StreamId from) =>
        g.EntriesRead != ConsumerGroup.InvalidEntriesRead && !RangeHasTombstones(from, StreamId.Max)
        && (Length == 0 || g.LastDelivered >= FirstId);

    /// <summary>XINFO's lag of a group, or null when it cannot be known.</summary>
    public long? Lag(ConsumerGroup g)
    {
        if (EntriesAdded == 0) return 0;
        if (CounterIsExact(g, g.LastDelivered)) return EntriesAdded - g.EntriesRead;
        long read = EstimateEntriesRead(g.LastDelivered);
        return read == ConsumerGroup.InvalidEntriesRead ? null : EntriesAdded - read;
    }

    /// <summary>Deep copy: entries are immutable and shared; groups, consumers and pending entries are copied.</summary>
    public override RedisObject Clone()
    {
        var c = new RedisStream { LastId = LastId, MaxDeletedId = MaxDeletedId, EntriesAdded = EntriesAdded };
        foreach (var e in Log.All()) c.Log.Append(e);
        foreach (var g in Groups)
        {
            var cg = new ConsumerGroup(g.Name, g.LastDelivered, g.EntriesRead);
            foreach (var consumer in g.Consumers)
            {
                cg.AddConsumer(new StreamConsumer(consumer.Name, consumer.SeenTime) { ActiveTime = consumer.ActiveTime });
            }

            foreach (var id in g.PendingOrder)
            {
                var p = g.Pending[id];
                cg.AddPending(new PendingEntry(id, p.Owner is null ? null : cg.FindConsumer(p.Owner.Name), p.DeliveryTime, p.DeliveryCount));
            }

            c.Groups.Add(cg);
        }

        return c;
    }
}
