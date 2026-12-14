using System.Runtime.CompilerServices;

namespace RedisClone.DataStructures;

/// <summary>Score range for ZRANGEBYSCORE: "(1.5" is exclusive, "-inf"/"+inf" are unbounded.</summary>
public readonly record struct ScoreRange(double Min, bool MinExclusive, double Max, bool MaxExclusive)
{
    public bool AboveMin(double v) => MinExclusive ? v > Min : v >= Min;
    public bool BelowMax(double v) => MaxExclusive ? v < Max : v <= Max;
    public bool IsEmpty => Min > Max || (Min == Max && (MinExclusive || MaxExclusive));
}

/// <summary>Lexicographic range for ZRANGEBYLEX: "[a" inclusive, "(a" exclusive, "-" / "+" unbounded.</summary>
public readonly record struct LexRange(byte[]? Min, bool MinExclusive, bool MinInfinite, byte[]? Max, bool MaxExclusive, bool MaxInfinite)
{
    public bool AboveMin(byte[] v)
    {
        if (MinInfinite) return Min is null; // "-" is -inf; a lone "+" as min matches nothing
        int c = v.AsSpan().SequenceCompareTo(Min);
        return MinExclusive ? c > 0 : c >= 0;
    }

    public bool BelowMax(byte[] v)
    {
        if (MaxInfinite) return Max is null;
        int c = v.AsSpan().SequenceCompareTo(Max);
        return MaxExclusive ? c < 0 : c <= 0;
    }
}

/// <summary>
/// The skip list behind sorted sets, following Redis' zskiplist: elements ordered by (score, member),
/// a backward pointer on level 0 for reverse iteration, and a <b>span</b> on every forward link holding
/// how many level-0 nodes it jumps. Summing spans along the search path gives an element's rank in
/// O(log n), which is what makes ZRANK and ZRANGE by index fast.
/// <para>
/// Why a skip list rather than a balanced tree: equal expected complexity, far simpler code (no
/// rotations), cheap in-order range scans, and rank queries come almost for free via spans.
/// </para>
/// </summary>
public sealed class SkipList
{
    public const int MaxLevel = 32;
    private const int Probability = 0x4000; // P = 0.25 in 16-bit fixed point, like Redis

    /// <summary>One forward link and its span. Kept together in one array: one allocation per node, not two.</summary>
    internal struct Link
    {
        public Node? Forward;
        public long Span;
    }

    public sealed class Node
    {
        internal Node(byte[] member, double score, int level)
        {
            Member = member;
            Score = score;
            Levels = new Link[level];
        }

        public byte[] Member { get; }
        public double Score { get; internal set; }
        public Node? Backward { get; internal set; }
        internal readonly Link[] Levels;

        public Node? Next => Levels[0].Forward;
    }

    private readonly Node _header = new([], 0, MaxLevel);
    private readonly Node[] _update = new Node[MaxLevel];
    private readonly Random _random;
    private Node? _tail;
    private int _level = 1;

    public SkipList(Random? random = null) => _random = random ?? Random.Shared;

    public long Length { get; private set; }

    public int Level => _level;

    public Node? First => _header.Levels[0].Forward;

    public Node? Last => _tail;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool Less(double s1, byte[] m1, double s2, byte[] m2) =>
        s1 < s2 || (s1 == s2 && m1.AsSpan().SequenceCompareTo(m2) < 0);

    private int RandomLevel()
    {
        int level = 1;
        while (level < MaxLevel && (_random.Next() & 0xFFFF) < Probability) level++;
        return level;
    }

    /// <summary>Inserts a member that is not already present (the caller's dictionary guarantees that).</summary>
    public Node Insert(double score, byte[] member)
    {
        var update = _update; // reused: the owning shard is single-threaded
        Span<long> rank = stackalloc long[MaxLevel];

        var x = _header;
        for (int i = _level - 1; i >= 0; i--)
        {
            rank[i] = i == _level - 1 ? 0 : rank[i + 1];
            while (x.Levels[i].Forward is { } f && Less(f.Score, f.Member, score, member))
            {
                rank[i] += x.Levels[i].Span;
                x = f;
            }

            update[i] = x;
        }

        int level = RandomLevel();
        if (level > _level)
        {
            for (int i = _level; i < level; i++)
            {
                rank[i] = 0;
                update[i] = _header;
                update[i].Levels[i].Span = Length;
            }

            _level = level;
        }

        var node = new Node(member, score, level);
        for (int i = 0; i < level; i++)
        {
            node.Levels[i].Forward = update[i].Levels[i].Forward;
            update[i].Levels[i].Forward = node;
            // rank[0] - rank[i] = number of nodes between update[i] and the new node's position.
            node.Levels[i].Span = update[i].Levels[i].Span - (rank[0] - rank[i]);
            update[i].Levels[i].Span = rank[0] - rank[i] + 1;
        }

        // Levels above the new node's height now jump over one more element.
        for (int i = level; i < _level; i++) update[i].Levels[i].Span++;

        node.Backward = update[0] == _header ? null : update[0];
        if (node.Levels[0].Forward is { } next) next.Backward = node;
        else _tail = node;
        Length++;
        return node;
    }

    public bool Delete(double score, byte[] member)
    {
        var update = _update;
        var x = _header;
        for (int i = _level - 1; i >= 0; i--)
        {
            while (x.Levels[i].Forward is { } f && Less(f.Score, f.Member, score, member)) x = f;
            update[i] = x;
        }

        var target = x.Levels[0].Forward;
        if (target is null || target.Score != score || !target.Member.AsSpan().SequenceEqual(member)) return false;
        DeleteNode(target, update);
        return true;
    }

    private void DeleteNode(Node x, Node[] update)
    {
        for (int i = 0; i < _level; i++)
        {
            if (update[i].Levels[i].Forward == x)
            {
                update[i].Levels[i].Span += x.Levels[i].Span - 1;
                update[i].Levels[i].Forward = x.Levels[i].Forward;
            }
            else
            {
                update[i].Levels[i].Span--;
            }
        }

        if (x.Levels[0].Forward is { } next) next.Backward = x.Backward;
        else _tail = x.Backward;
        while (_level > 1 && _header.Levels[_level - 1].Forward is null) _level--;
        Length--;
    }

    /// <summary>
    /// Changes a member's score. If the node stays between its neighbours the score is updated in place
    /// (the common case for small increments); otherwise it is removed and re-inserted.
    /// </summary>
    public Node UpdateScore(double currentScore, byte[] member, double newScore)
    {
        var update = _update;
        var x = _header;
        for (int i = _level - 1; i >= 0; i--)
        {
            while (x.Levels[i].Forward is { } f && Less(f.Score, f.Member, currentScore, member)) x = f;
            update[i] = x;
        }

        var node = x.Levels[0].Forward ?? throw new InvalidOperationException("member not in skip list");
        if ((node.Backward is null || node.Backward.Score < newScore) &&
            (node.Levels[0].Forward is null || node.Levels[0].Forward!.Score > newScore))
        {
            node.Score = newScore;
            return node;
        }

        DeleteNode(node, update);
        return Insert(newScore, node.Member);
    }

    /// <summary>1-based rank of (score, member), or 0 if absent. O(log n) thanks to spans.</summary>
    public long GetRank(double score, byte[] member)
    {
        long rank = 0;
        var x = _header;
        for (int i = _level - 1; i >= 0; i--)
        {
            while (x.Levels[i].Forward is { } f && (Less(f.Score, f.Member, score, member) || (f.Score == score && f.Member.AsSpan().SequenceEqual(member))))
            {
                rank += x.Levels[i].Span;
                x = f;
            }

            if (x != _header && x.Score == score && x.Member.AsSpan().SequenceEqual(member)) return rank;
        }

        return 0;
    }

    /// <summary>Element at a 1-based rank, or null. O(log n).</summary>
    public Node? GetByRank(long rank)
    {
        if (rank < 1 || rank > Length) return null;
        long traversed = 0;
        var x = _header;
        for (int i = _level - 1; i >= 0; i--)
        {
            while (x.Levels[i].Forward is { } f && traversed + x.Levels[i].Span <= rank)
            {
                traversed += x.Levels[i].Span;
                x = f;
            }

            if (traversed == rank) return x;
        }

        return null;
    }

    public Node? FirstInRange(in ScoreRange r)
    {
        if (r.IsEmpty || _tail is null || !r.AboveMin(_tail.Score) || !r.BelowMax(First!.Score)) return null;
        var x = _header;
        for (int i = _level - 1; i >= 0; i--)
        {
            while (x.Levels[i].Forward is { } f && !r.AboveMin(f.Score)) x = f;
        }

        var n = x.Levels[0].Forward;
        return n is not null && r.BelowMax(n.Score) ? n : null;
    }

    public Node? LastInRange(in ScoreRange r)
    {
        if (r.IsEmpty || _tail is null || !r.AboveMin(_tail.Score) || !r.BelowMax(First!.Score)) return null;
        var x = _header;
        for (int i = _level - 1; i >= 0; i--)
        {
            while (x.Levels[i].Forward is { } f && r.BelowMax(f.Score)) x = f;
        }

        return x != _header && r.AboveMin(x.Score) ? x : null;
    }

    /// <summary>Redis' zslIsInLexRange: quick rejection using the tail and head before walking.</summary>
    private bool IsInLexRange(in LexRange r)
    {
        if (r.Min is not null && r.Max is not null && !r.MinInfinite && !r.MaxInfinite)
        {
            int c = r.Min.AsSpan().SequenceCompareTo(r.Max);
            if (c > 0 || (c == 0 && (r.MinExclusive || r.MaxExclusive))) return false;
        }

        return _tail is not null && r.AboveMin(_tail.Member) && r.BelowMax(First!.Member);
    }

    public Node? FirstInLexRange(in LexRange r)
    {
        if (!IsInLexRange(r)) return null;
        var x = _header;
        for (int i = _level - 1; i >= 0; i--)
        {
            while (x.Levels[i].Forward is { } f && !r.AboveMin(f.Member)) x = f;
        }

        var n = x.Levels[0].Forward;
        return n is not null && r.BelowMax(n.Member) ? n : null;
    }

    public Node? LastInLexRange(in LexRange r)
    {
        if (!IsInLexRange(r)) return null;
        var x = _header;
        for (int i = _level - 1; i >= 0; i--)
        {
            while (x.Levels[i].Forward is { } f && r.BelowMax(f.Member)) x = f;
        }

        return x != _header && r.AboveMin(x.Member) ? x : null;
    }

    /// <summary>Checks every structural invariant. Used by tests (O(n · levels)).</summary>
    internal void Validate()
    {
        long count = 0;
        Node? prev = null;
        for (var n = First; n is not null; n = n.Next)
        {
            if (prev is not null && !Less(prev.Score, prev.Member, n.Score, n.Member)) throw new InvalidOperationException("order violated");
            if (n.Backward != prev) throw new InvalidOperationException("backward pointer wrong");
            prev = n;
            count++;
        }

        if (count != Length) throw new InvalidOperationException("length wrong");
        if (_tail != prev) throw new InvalidOperationException("tail wrong");

        // Every span must equal the number of level-0 steps it skips.
        for (int lvl = 0; lvl < _level; lvl++)
        {
            Node x = _header;
            long pos = 0;
            while (x.Levels[lvl].Forward is { } f)
            {
                long steps = 0;
                var y = x;
                do
                {
                    y = y == _header ? First! : y.Next!;
                    steps++;
                }
                while (y != f);
                if (x.Levels[lvl].Span != steps) throw new InvalidOperationException($"span wrong at level {lvl}, pos {pos}");
                pos += steps;
                x = f;
            }
        }
    }
}
