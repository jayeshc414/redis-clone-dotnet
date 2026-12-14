using RedisClone.DataStructures;
using RedisClone.Protocol;
using RedisClone.Storage;
using static RedisClone.Commands.CommandFlags;

namespace RedisClone.Commands;

public static class SortedSetCommands
{
    public static void Register(CommandTable t)
    {
        t.Add("zadd", -4, Write | Fast, 1, 1, 1, ZAdd);
        t.Add("zincrby", 4, Write | Fast, 1, 1, 1, ZIncrBy);
        t.Add("zscore", 3, ReadOnly | Fast, 1, 1, 1, ZScore);
        t.Add("zmscore", -3, ReadOnly | Fast, 1, 1, 1, ZMScore);
        t.Add("zcard", 2, ReadOnly | Fast, 1, 1, 1, (c, a) => { if (c.TryLookup<RedisSortedSet>(a[1].Span, false, out _, out var z)) c.Writer.WriteInteger(z?.Count ?? 0); });
        t.Add("zrem", -3, Write | Fast, 1, 1, 1, ZRem);
        t.Add("zrank", -3, ReadOnly | Fast, 1, 1, 1, (c, a) => ZRank(c, a, reverse: false));
        t.Add("zrevrank", -3, ReadOnly | Fast, 1, 1, 1, (c, a) => ZRank(c, a, reverse: true));
        t.Add("zcount", 4, ReadOnly | Fast, 1, 1, 1, ZCount);
        t.Add("zlexcount", 4, ReadOnly | Fast, 1, 1, 1, ZLexCount);
        t.Add("zrange", -4, ReadOnly, 1, 1, 1, (c, a) => ZRange(c, a, Kind.Auto, reverse: false, legacy: false));
        t.Add("zrevrange", -4, ReadOnly, 1, 1, 1, (c, a) => ZRange(c, a, Kind.Rank, reverse: true, legacy: true));
        t.Add("zrangebyscore", -4, ReadOnly, 1, 1, 1, (c, a) => ZRange(c, a, Kind.Score, reverse: false, legacy: true));
        t.Add("zrevrangebyscore", -4, ReadOnly, 1, 1, 1, (c, a) => ZRange(c, a, Kind.Score, reverse: true, legacy: true));
        t.Add("zrangebylex", -4, ReadOnly, 1, 1, 1, (c, a) => ZRange(c, a, Kind.Lex, reverse: false, legacy: true));
        t.Add("zrevrangebylex", -4, ReadOnly, 1, 1, 1, (c, a) => ZRange(c, a, Kind.Lex, reverse: true, legacy: true));
        t.Add("zremrangebyrank", 4, Write, 1, 1, 1, (c, a) => ZRemRange(c, a, Kind.Rank));
        t.Add("zremrangebyscore", 4, Write, 1, 1, 1, (c, a) => ZRemRange(c, a, Kind.Score));
        t.Add("zremrangebylex", 4, Write, 1, 1, 1, (c, a) => ZRemRange(c, a, Kind.Lex));
        t.Add("zpopmin", -2, Write | Fast, 1, 1, 1, (c, a) => ZPop(c, a, max: false));
        t.Add("zpopmax", -2, Write | Fast, 1, 1, 1, (c, a) => ZPop(c, a, max: true));
        t.Add("zunionstore", -4, Write, 1, 1, 1, (c, a) => ZStore(c, a, union: true));
        t.Add("zinterstore", -4, Write, 1, 1, 1, (c, a) => ZStore(c, a, union: false));
        t.Add("zscan", -3, ReadOnly, 1, 1, 1, ZScan);
    }

    private enum Kind { Auto, Rank, Score, Lex }

    private static readonly byte[] ZAddName = "ZADD"u8.ToArray();

    // ------------------------------------------------------------------ parsing

    internal static bool TryParseScoreBound(ReadOnlySpan<byte> s, out double value, out bool exclusive)
    {
        exclusive = s.Length > 0 && s[0] == (byte)'(';
        if (exclusive) s = s[1..];
        return RespReader.TryParseDouble(s, out value);
    }

    private static bool TryParseScoreRange(ReadOnlyMemory<byte> min, ReadOnlyMemory<byte> max, out ScoreRange range)
    {
        range = default;
        if (!TryParseScoreBound(min.Span, out double lo, out bool loEx) || !TryParseScoreBound(max.Span, out double hi, out bool hiEx)) return false;
        range = new ScoreRange(lo, loEx, hi, hiEx);
        return true;
    }

    private static bool TryParseLexBound(ReadOnlySpan<byte> s, out byte[]? value, out bool exclusive, out bool infinite, bool isMin)
    {
        value = null;
        exclusive = false;
        infinite = false;
        if (s.Length == 1 && s[0] == (byte)'-')
        {
            infinite = true;
            if (!isMin) value = []; // "-" as max: nothing is below -inf
            return true;
        }

        if (s.Length == 1 && s[0] == (byte)'+')
        {
            infinite = true;
            if (isMin) value = []; // "+" as min: nothing is above +inf
            return true;
        }

        if (s.Length == 0 || (s[0] != (byte)'(' && s[0] != (byte)'[')) return false;
        exclusive = s[0] == (byte)'(';
        value = s[1..].ToArray();
        return true;
    }

    private static bool TryParseLexRange(ReadOnlyMemory<byte> min, ReadOnlyMemory<byte> max, out LexRange range)
    {
        range = default;
        if (!TryParseLexBound(min.Span, out var lo, out bool loEx, out bool loInf, isMin: true) ||
            !TryParseLexBound(max.Span, out var hi, out bool hiEx, out bool hiInf, isMin: false)) return false;
        range = new LexRange(lo, loEx, loInf, hi, hiEx, hiInf);
        return true;
    }

    // ------------------------------------------------------------------ ZADD / ZINCRBY

    private static void ZAdd(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        bool nx = false, xx = false, gt = false, lt = false, ch = false, incr = false;
        int i = 2;
        for (; i < a.Length; i++)
        {
            if (Args.Is(a[i], "NX"u8)) nx = true;
            else if (Args.Is(a[i], "XX"u8)) xx = true;
            else if (Args.Is(a[i], "GT"u8)) gt = true;
            else if (Args.Is(a[i], "LT"u8)) lt = true;
            else if (Args.Is(a[i], "CH"u8)) ch = true;
            else if (Args.Is(a[i], "INCR"u8)) incr = true;
            else break;
        }

        int pairs = a.Length - i;
        if (pairs == 0 || pairs % 2 != 0)
        {
            ctx.Writer.WriteRaw(Errors.Syntax);
            return;
        }

        if (nx && xx)
        {
            ctx.Writer.WriteError("ERR XX and NX options at the same time are not compatible");
            return;
        }

        if ((gt && nx) || (lt && nx) || (gt && lt))
        {
            ctx.Writer.WriteError("ERR GT, LT, and/or NX options at the same time are not compatible");
            return;
        }

        if (incr && pairs != 2)
        {
            ctx.Writer.WriteError("ERR INCR option supports a single increment-element pair");
            return;
        }

        // Validate every score before touching the dataset: ZADD is all-or-nothing.
        var scores = new double[pairs / 2];
        for (int p = 0; p < scores.Length; p++)
        {
            if (!Args.TryDouble(a[i + p * 2], out scores[p]))
            {
                ctx.Writer.WriteRaw(Errors.NotFloat);
                return;
            }
        }

        if (!ctx.TryLookup<RedisSortedSet>(a[1].Span, true, out _, out var z)) return;
        if (z is null)
        {
            if (xx)
            {
                if (incr) ctx.Writer.WriteNull();
                else ctx.Writer.WriteInteger(0);
                return;
            }

            z = ctx.GetOrCreate<RedisSortedSet>(a[1].Span)!;
        }

        int added = 0, changed = 0;
        double incrResult = 0;
        bool incrApplied = false;
        for (int p = 0; p < scores.Length; p++)
        {
            var member = a[i + p * 2 + 1].Span;
            double score = scores[p];
            bool exists = z.Lookup.TryGetValue(member, out double current);
            if ((nx && exists) || (xx && !exists)) continue;
            if (incr)
            {
                score = exists ? current + score : score;
                if (double.IsNaN(score))
                {
                    ctx.Writer.WriteError("ERR resulting score is not a number (NaN)");
                    ctx.DeleteIfEmpty(a[1].Span, z.Count);
                    return;
                }
            }

            if (exists && ((gt && score <= current) || (lt && score >= current))) continue;
            if (!exists) added++;
            else if (score != current) changed++;
            z.Set(member, score);
            incrResult = score;
            incrApplied = true;
        }

        if (added + changed > 0) ctx.KeyModified(a[1].Span, added + changed);
        ctx.DeleteIfEmpty(a[1].Span, z.Count);
        if (incr)
        {
            if (incrApplied)
            {
                ctx.Writer.WriteDouble(incrResult);
                ctx.Propagate(ZAddName, a[1], FormatScore(incrResult), a[^1]); // the result, not the delta
            }
            else
            {
                ctx.Writer.WriteNull();
            }
        }
        else
        {
            ctx.Writer.WriteInteger(ch ? added + changed : added);
        }
    }

    private static byte[] FormatScore(double v)
    {
        Span<byte> buf = stackalloc byte[32];
        return buf[..RespWriter.FormatDouble(v, buf)].ToArray();
    }

    private static void ZIncrBy(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!Args.TryDouble(a[2], out double delta))
        {
            ctx.Writer.WriteRaw(Errors.NotFloat);
            return;
        }

        if (!ctx.TryLookup<RedisSortedSet>(a[1].Span, true, out _, out var existing)) return;
        double current = 0;
        existing?.Lookup.TryGetValue(a[3].Span, out current);
        double score = current + delta;
        if (double.IsNaN(score))
        {
            ctx.Writer.WriteError("ERR resulting score is not a number (NaN)");
            return;
        }

        var z = existing ?? ctx.GetOrCreate<RedisSortedSet>(a[1].Span)!;
        z.Set(a[3].Span, score);
        ctx.KeyModified(a[1].Span);
        ctx.Writer.WriteDouble(score);
        ctx.Propagate(ZAddName, a[1], FormatScore(score), a[3]);
    }

    // ------------------------------------------------------------------ point queries

    private static void ZScore(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!ctx.TryLookup<RedisSortedSet>(a[1].Span, false, out _, out var z)) return;
        if (z is not null && z.Lookup.TryGetValue(a[2].Span, out double s)) ctx.Writer.WriteDouble(s);
        else ctx.Writer.WriteNull();
    }

    private static void ZMScore(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!ctx.TryLookup<RedisSortedSet>(a[1].Span, false, out _, out var z)) return;
        ctx.Writer.WriteArrayHeader(a.Length - 2);
        for (int i = 2; i < a.Length; i++)
        {
            if (z is not null && z.Lookup.TryGetValue(a[i].Span, out double s)) ctx.Writer.WriteDouble(s);
            else ctx.Writer.WriteNull();
        }
    }

    private static void ZRem(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!ctx.TryLookup<RedisSortedSet>(a[1].Span, true, out _, out var z)) return;
        int removed = 0;
        if (z is not null)
        {
            for (int i = 2; i < a.Length; i++)
            {
                if (z.Remove(a[i].Span)) removed++;
            }

            if (removed > 0) ctx.KeyModified(a[1].Span, removed);
            ctx.DeleteIfEmpty(a[1].Span, z.Count);
        }

        ctx.Writer.WriteInteger(removed);
    }

    private static void ZRank(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a, bool reverse)
    {
        bool withScore = false;
        if (a.Length == 4 && Args.Is(a[3], "WITHSCORE"u8)) withScore = true;
        else if (a.Length != 3)
        {
            ctx.Writer.WriteRaw(Errors.Syntax);
            return;
        }

        if (!ctx.TryLookup<RedisSortedSet>(a[1].Span, false, out _, out var z)) return;
        if (z is null || !z.Lookup.TryGetValue(a[2].Span, out var member, out double score))
        {
            if (withScore) ctx.Writer.WriteNullArray();
            else ctx.Writer.WriteNull();
            return;
        }

        long rank = z.List.GetRank(score, member) - 1;
        if (reverse) rank = z.Count - 1 - rank;
        if (withScore)
        {
            ctx.Writer.WriteArrayHeader(2);
            ctx.Writer.WriteInteger(rank);
            ctx.Writer.WriteDouble(score);
        }
        else
        {
            ctx.Writer.WriteInteger(rank);
        }
    }

    private static void ZCount(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!TryParseScoreRange(a[2], a[3], out var range))
        {
            ctx.Writer.WriteError("ERR min or max is not a float");
            return;
        }

        if (!ctx.TryLookup<RedisSortedSet>(a[1].Span, false, out _, out var z)) return;
        long count = 0;
        if (z is not null && z.List.FirstInRange(range) is { } first)
        {
            // Two O(log n) rank lookups instead of walking the range.
            var last = z.List.LastInRange(range)!;
            count = z.List.GetRank(last.Score, last.Member) - z.List.GetRank(first.Score, first.Member) + 1;
        }

        ctx.Writer.WriteInteger(count);
    }

    private static void ZLexCount(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!TryParseLexRange(a[2], a[3], out var range))
        {
            ctx.Writer.WriteError("ERR min or max not valid string range item");
            return;
        }

        if (!ctx.TryLookup<RedisSortedSet>(a[1].Span, false, out _, out var z)) return;
        long count = 0;
        if (z is not null && z.List.FirstInLexRange(range) is { } first && z.List.LastInLexRange(range) is { } last)
        {
            long r1 = z.List.GetRank(first.Score, first.Member), r2 = z.List.GetRank(last.Score, last.Member);
            count = Math.Max(0, r2 - r1 + 1);
        }

        ctx.Writer.WriteInteger(count);
    }

    // ------------------------------------------------------------------ ranges

    /// <summary>
    /// Every ZRANGE flavour funnels through here. <paramref name="legacy"/> commands (ZREVRANGE,
    /// ZRANGEBYSCORE...) have their kind and direction fixed by name; ZRANGE takes BYSCORE/BYLEX/REV.
    /// </summary>
    private static void ZRange(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a, Kind kind, bool reverse, bool legacy)
    {
        bool withScores = false, hasLimit = false;
        long offset = 0, limit = -1;
        for (int i = 4; i < a.Length; i++)
        {
            if (Args.Is(a[i], "WITHSCORES"u8) && kind != Kind.Lex) withScores = true;
            else if (Args.Is(a[i], "LIMIT"u8) && i + 2 < a.Length)
            {
                if (!Args.ReadLong(ctx, a[i + 1], out offset) || !Args.ReadLong(ctx, a[i + 2], out limit)) return;
                hasLimit = true;
                i += 2;
            }
            else if (!legacy && Args.Is(a[i], "BYSCORE"u8) && kind == Kind.Auto) kind = Kind.Score;
            else if (!legacy && Args.Is(a[i], "BYLEX"u8) && kind == Kind.Auto) kind = Kind.Lex;
            else if (!legacy && Args.Is(a[i], "REV"u8)) reverse = true;
            else
            {
                ctx.Writer.WriteRaw(Errors.Syntax);
                return;
            }
        }

        if (kind == Kind.Auto) kind = Kind.Rank;
        if (withScores && kind == Kind.Lex)
        {
            ctx.Writer.WriteError("ERR syntax error, WITHSCORES not supported in combination with BYLEX");
            return;
        }

        if (hasLimit && kind == Kind.Rank)
        {
            ctx.Writer.WriteError("ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX");
            return;
        }

        // Reverse score/lex ranges take (max, min).
        var minArg = reverse && kind != Kind.Rank ? a[3] : a[2];
        var maxArg = reverse && kind != Kind.Rank ? a[2] : a[3];

        var result = new List<SkipList.Node>();
        ScoreRange scoreRange = default;
        LexRange lexRange = default;
        long start = 0, end = 0;
        switch (kind)
        {
            case Kind.Rank:
                if (!Args.ReadLong(ctx, a[2], out start) || !Args.ReadLong(ctx, a[3], out end)) return;
                break;
            case Kind.Score:
                if (!TryParseScoreRange(minArg, maxArg, out scoreRange))
                {
                    ctx.Writer.WriteError("ERR min or max is not a float");
                    return;
                }

                break;
            case Kind.Lex:
                if (!TryParseLexRange(minArg, maxArg, out lexRange))
                {
                    ctx.Writer.WriteError("ERR min or max not valid string range item");
                    return;
                }

                break;
        }

        if (!ctx.TryLookup<RedisSortedSet>(a[1].Span, false, out _, out var z)) return;
        if (z is not null)
        {
            var list = z.List;
            if (kind == Kind.Rank)
            {
                if (Ranges.Normalize(start, end, z.Count, out start, out end))
                {
                    // Jump straight to the first rank in O(log n), then walk level 0.
                    var n = reverse ? list.GetByRank(z.Count - start) : list.GetByRank(start + 1);
                    for (long r = start; r <= end && n is not null; r++)
                    {
                        result.Add(n);
                        n = reverse ? n.Backward : n.Next;
                    }
                }
            }
            else if (offset >= 0)
            {
                var n = kind == Kind.Score
                    ? (reverse ? list.LastInRange(scoreRange) : list.FirstInRange(scoreRange))
                    : (reverse ? list.LastInLexRange(lexRange) : list.FirstInLexRange(lexRange));
                for (long skip = offset; skip > 0 && n is not null; skip--) n = reverse ? n.Backward : n.Next;
                while (n is not null && (limit < 0 || result.Count < limit))
                {
                    bool inRange = kind == Kind.Score
                        ? (reverse ? scoreRange.AboveMin(n.Score) : scoreRange.BelowMax(n.Score))
                        : (reverse ? lexRange.AboveMin(n.Member) : lexRange.BelowMax(n.Member));
                    if (!inRange) break;
                    result.Add(n);
                    n = reverse ? n.Backward : n.Next;
                }
            }
        }

        WriteNodes(ctx.Writer, result, withScores);
    }

    /// <summary>RESP2: flat [m1, s1, m2, s2]; RESP3: [[m1, s1], [m2, s2]] (what Redis 7 sends).</summary>
    private static void WriteNodes(RespWriter w, List<SkipList.Node> nodes, bool withScores)
    {
        bool pairs = withScores && w.IsResp3;
        w.WriteArrayHeader(withScores && !pairs ? nodes.Count * 2 : nodes.Count);
        foreach (var n in nodes)
        {
            if (pairs) w.WriteArrayHeader(2);
            w.WriteBulkString(n.Member);
            if (withScores) w.WriteDouble(n.Score);
        }
    }

    private static void ZRemRange(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a, Kind kind)
    {
        long start = 0, end = 0;
        ScoreRange sr = default;
        LexRange lr = default;
        if (kind == Kind.Rank && (!Args.ReadLong(ctx, a[2], out start) || !Args.ReadLong(ctx, a[3], out end))) return;
        if (kind == Kind.Score && !TryParseScoreRange(a[2], a[3], out sr))
        {
            ctx.Writer.WriteError("ERR min or max is not a float");
            return;
        }

        if (kind == Kind.Lex && !TryParseLexRange(a[2], a[3], out lr))
        {
            ctx.Writer.WriteError("ERR min or max not valid string range item");
            return;
        }

        if (!ctx.TryLookup<RedisSortedSet>(a[1].Span, true, out _, out var z)) return;
        var victims = new List<byte[]>();
        if (z is not null)
        {
            SkipList.Node? n = null;
            long remaining = long.MaxValue;
            if (kind == Kind.Rank)
            {
                if (Ranges.Normalize(start, end, z.Count, out start, out end))
                {
                    n = z.List.GetByRank(start + 1);
                    remaining = end - start + 1;
                }
            }
            else
            {
                n = kind == Kind.Score ? z.List.FirstInRange(sr) : z.List.FirstInLexRange(lr);
            }

            while (n is not null && remaining-- > 0)
            {
                if (kind == Kind.Score && !sr.BelowMax(n.Score)) break;
                if (kind == Kind.Lex && !lr.BelowMax(n.Member)) break;
                victims.Add(n.Member);
                n = n.Next;
            }

            foreach (var m in victims) z.Remove(m);
            if (victims.Count > 0) ctx.KeyModified(a[1].Span, victims.Count);
            ctx.DeleteIfEmpty(a[1].Span, z.Count);
        }

        ctx.Writer.WriteInteger(victims.Count);
    }

    private static void ZPop(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a, bool max)
    {
        long count = 1;
        bool hasCount = a.Length == 3;
        if (a.Length > 3)
        {
            ctx.Writer.WriteRaw(Errors.Syntax);
            return;
        }

        if (hasCount && (!Args.TryLong(a[2], out count) || count < 0))
        {
            ctx.Writer.WriteError("ERR value is out of range, must be positive");
            return;
        }

        if (!ctx.TryLookup<RedisSortedSet>(a[1].Span, true, out _, out var z)) return;
        var popped = new List<SkipList.Node>();
        if (z is not null)
        {
            while (popped.Count < count && (max ? z.List.Last : z.List.First) is { } n)
            {
                popped.Add(n);
                z.Remove(n.Member);
            }

            if (popped.Count > 0) ctx.KeyModified(a[1].Span, popped.Count);
            ctx.DeleteIfEmpty(a[1].Span, z.Count);
        }

        // Without COUNT RESP3 replies with one flat [member, score] pair.
        if (!hasCount && ctx.Writer.IsResp3)
        {
            ctx.Writer.WriteArrayHeader(popped.Count == 0 ? 0 : 2);
            foreach (var n in popped)
            {
                ctx.Writer.WriteBulkString(n.Member);
                ctx.Writer.WriteDouble(n.Score);
            }

            return;
        }

        WriteNodes(ctx.Writer, popped, withScores: true);
    }

    private static void ZStore(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a, bool union)
    {
        if (!Args.TryLong(a[2], out long numKeys) || numKeys < 1)
        {
            ctx.Writer.WriteError($"ERR at least 1 input key is needed for '{ctx.Command.Name}' command");
            return;
        }

        if (numKeys > a.Length - 3)
        {
            ctx.Writer.WriteRaw(Errors.Syntax);
            return;
        }

        var weights = Enumerable.Repeat(1.0, (int)numKeys).ToArray();
        int aggregate = 0; // 0 sum, 1 min, 2 max
        for (int i = 3 + (int)numKeys; i < a.Length; i++)
        {
            if (Args.Is(a[i], "WEIGHTS"u8) && i + numKeys < a.Length)
            {
                for (int w = 0; w < numKeys; w++)
                {
                    if (!Args.TryDouble(a[i + 1 + w], out weights[w]))
                    {
                        ctx.Writer.WriteError("ERR weight value is not a float");
                        return;
                    }
                }

                i += (int)numKeys;
            }
            else if (Args.Is(a[i], "AGGREGATE"u8) && i + 1 < a.Length)
            {
                i++;
                if (Args.Is(a[i], "SUM"u8)) aggregate = 0;
                else if (Args.Is(a[i], "MIN"u8)) aggregate = 1;
                else if (Args.Is(a[i], "MAX"u8)) aggregate = 2;
                else
                {
                    ctx.Writer.WriteRaw(Errors.Syntax);
                    return;
                }
            }
            else
            {
                ctx.Writer.WriteRaw(Errors.Syntax);
                return;
            }
        }

        // Inputs may be sorted sets or plain sets (score 1), as in Redis.
        var inputs = new List<IEnumerable<(byte[] Member, double Score)>?>();
        for (int k = 0; k < numKeys; k++)
        {
            var e = ctx.LookupWrite(a[3 + k].Span);
            switch (e?.Value)
            {
                case null: inputs.Add(null); break;
                case RedisSortedSet zs: inputs.Add(zs.Scores.Select(kv => (kv.Key, kv.Value)).ToList()); break;
                case RedisSet s: inputs.Add(s.Members.Select(m => (m, 1.0)).ToList()); break;
                default:
                    ctx.Writer.WriteRaw(Errors.WrongType);
                    return;
            }
        }

        double Aggregate(double cur, double v)
        {
            double r = aggregate switch { 1 => Math.Min(cur, v), 2 => Math.Max(cur, v), _ => cur + v };
            return double.IsNaN(r) ? 0 : r; // inf + -inf
        }

        var acc = new Dictionary<byte[], double>(ByteArrayComparer.Instance);
        for (int k = 0; k < inputs.Count; k++)
        {
            var input = inputs[k];
            if (input is null)
            {
                if (union) continue;
                acc.Clear(); // intersection with an empty set
                break;
            }

            if (!union && k > 0)
            {
                var next = new Dictionary<byte[], double>(ByteArrayComparer.Instance);
                foreach (var (m, s) in input)
                {
                    if (acc.TryGetValue(m, out double cur)) next[m] = Aggregate(cur, Weighted(s, weights[k]));
                }

                acc = next;
                continue;
            }

            foreach (var (m, s) in input)
            {
                double v = Weighted(s, weights[k]);
                acc[m] = acc.TryGetValue(m, out double cur) ? Aggregate(cur, v) : v;
            }
        }

        var dest = a[1].Span;
        ctx.Db.Remove(dest, ctx.Now);
        if (acc.Count > 0)
        {
            var z = new RedisSortedSet();
            foreach (var (m, s) in acc) z.Set(m, s);
            ctx.Db.Add(dest.ToArray(), z);
        }

        ctx.KeyModified(dest);
        ctx.Writer.WriteInteger(acc.Count);
    }

    private static double Weighted(double score, double weight)
    {
        double v = score * weight;
        return double.IsNaN(v) ? 0 : v; // inf * 0
    }

    private static void ZScan(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!KeyCommands.TryParseScanOptions(ctx, a, 3, allowType: false, out var match, out _, out _)) return;
        if (!ctx.TryLookup<RedisSortedSet>(a[1].Span, false, out _, out var z)) return;
        var items = new List<SkipList.Node>();
        for (var n = z?.List.First; n is not null; n = n.Next)
        {
            if (match is null || GlobMatcher.IsMatch(match, n.Member)) items.Add(n);
        }

        ctx.Writer.WriteArrayHeader(2);
        ctx.Writer.WriteBulkString("0"u8);
        ctx.Writer.WriteArrayHeader(items.Count * 2);
        Span<byte> buf = stackalloc byte[32];
        foreach (var n in items)
        {
            ctx.Writer.WriteBulkString(n.Member);
            ctx.Writer.WriteBulkString(buf[..RespWriter.FormatDouble(n.Score, buf)]);
        }
    }
}
