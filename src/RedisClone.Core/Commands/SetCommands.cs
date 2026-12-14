using RedisClone.Storage;
using static RedisClone.Commands.CommandFlags;

namespace RedisClone.Commands;

public static class SetCommands
{
    public static void Register(CommandTable t)
    {
        t.Add("sadd", -3, Write | Fast, 1, 1, 1, SAdd);
        t.Add("srem", -3, Write | Fast, 1, 1, 1, SRem);
        t.Add("smembers", 2, ReadOnly, 1, 1, 1, SMembers);
        t.Add("sismember", 3, ReadOnly | Fast, 1, 1, 1, (c, a) => { if (c.TryLookup<RedisSet>(a[1].Span, false, out _, out var s)) c.Writer.WriteInteger(s is not null && s.Lookup.Contains(a[2].Span) ? 1 : 0); });
        t.Add("smismember", -3, ReadOnly | Fast, 1, 1, 1, SMIsMember);
        t.Add("scard", 2, ReadOnly | Fast, 1, 1, 1, (c, a) => { if (c.TryLookup<RedisSet>(a[1].Span, false, out _, out var s)) c.Writer.WriteInteger(s?.Members.Count ?? 0); });
        t.Add("spop", -2, Write | Fast, 1, 1, 1, SPop);
        t.Add("srandmember", -2, ReadOnly, 1, 1, 1, SRandMember);
        t.Add("sinter", -2, ReadOnly, 1, -1, 1, (c, a) => Algebra(c, a, Op.Inter, store: false));
        t.Add("sunion", -2, ReadOnly, 1, -1, 1, (c, a) => Algebra(c, a, Op.Union, store: false));
        t.Add("sdiff", -2, ReadOnly, 1, -1, 1, (c, a) => Algebra(c, a, Op.Diff, store: false));
        t.Add("sinterstore", -3, Write, 1, -1, 1, (c, a) => Algebra(c, a, Op.Inter, store: true));
        t.Add("sunionstore", -3, Write, 1, -1, 1, (c, a) => Algebra(c, a, Op.Union, store: true));
        t.Add("sdiffstore", -3, Write, 1, -1, 1, (c, a) => Algebra(c, a, Op.Diff, store: true));
        t.Add("sintercard", -3, ReadOnly, 2, 2, 1, SInterCard);
        t.Add("smove", 4, Write | Fast, 1, 2, 1, SMove);
        t.Add("sscan", -3, ReadOnly, 1, 1, 1, SScan);
    }

    private enum Op { Inter, Union, Diff }

    private static void SAdd(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        var s = ctx.GetOrCreate<RedisSet>(a[1].Span);
        if (s is null) return;
        int added = 0;
        for (int i = 2; i < a.Length; i++)
        {
            if (!s.Lookup.Contains(a[i].Span) && s.Members.Add(Args.Copy(a[i]))) added++;
        }

        if (added > 0) ctx.KeyModified(a[1].Span, added);
        ctx.Writer.WriteInteger(added);
    }

    private static void SRem(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!ctx.TryLookup<RedisSet>(a[1].Span, true, out _, out var s)) return;
        int removed = 0;
        if (s is not null)
        {
            for (int i = 2; i < a.Length; i++)
            {
                if (s.Lookup.Remove(a[i].Span)) removed++;
            }

            if (removed > 0) ctx.KeyModified(a[1].Span, removed);
            ctx.DeleteIfEmpty(a[1].Span, s.Members.Count);
        }

        ctx.Writer.WriteInteger(removed);
    }

    private static void WriteSet(CommandContext ctx, IReadOnlyCollection<byte[]> members)
    {
        ctx.Writer.WriteSetHeader(members.Count);
        foreach (var m in members) ctx.Writer.WriteBulkString(m);
    }

    private static void SMembers(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!ctx.TryLookup<RedisSet>(a[1].Span, false, out _, out var s)) return;
        WriteSet(ctx, (IReadOnlyCollection<byte[]>?)s?.Members ?? []);
    }

    private static void SMIsMember(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!ctx.TryLookup<RedisSet>(a[1].Span, false, out _, out var s)) return;
        ctx.Writer.WriteArrayHeader(a.Length - 2);
        for (int i = 2; i < a.Length; i++) ctx.Writer.WriteInteger(s is not null && s.Lookup.Contains(a[i].Span) ? 1 : 0);
    }

    /// <summary>
    /// Picks random indexes in [0, length): distinct when count &gt;= 0 (at most length of them),
    /// with repetition when count &lt; 0 (exactly |count|). Same contract as SRANDMEMBER/HRANDFIELD.
    /// Costs O(count), not O(length), unless count is a large fraction of length.
    /// </summary>
    internal static List<int> PickRandom(int length, long count, Random random)
    {
        var result = new List<int>();
        if (length == 0) return result;
        if (count < 0)
        {
            for (long i = 0; i < -count; i++) result.Add(random.Next(length));
            return result;
        }

        int n = (int)Math.Min(count, length);
        if ((long)n * 3 < length)
        {
            // Few picks from many: rejection sampling, expected O(n) with < 1.5 tries per pick.
            var seen = new HashSet<int>(n);
            while (result.Count < n)
            {
                int i = random.Next(length);
                if (seen.Add(i)) result.Add(i);
            }

            return result;
        }

        // A large share: partial Fisher-Yates over an index array, uniform and without duplicates.
        var idx = new int[length];
        for (int i = 0; i < length; i++) idx[i] = i;
        for (int i = 0; i < n; i++)
        {
            int j = random.Next(i, length);
            (idx[i], idx[j]) = (idx[j], idx[i]);
            result.Add(idx[i]);
        }

        return result;
    }

    private static void SPop(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        long count = -1;
        if (a.Length == 3)
        {
            if (!Args.TryLong(a[2], out count) || count < 0)
            {
                ctx.Writer.WriteError("ERR value is out of range, must be positive");
                return;
            }
        }
        else if (a.Length > 3)
        {
            ctx.Writer.WriteRaw(Errors.Syntax);
            return;
        }

        if (!ctx.TryLookup<RedisSet>(a[1].Span, true, out _, out var s)) return;
        if (s is null)
        {
            if (count >= 0) ctx.Writer.WriteSetHeader(0);
            else ctx.Writer.WriteNull();
            return;
        }

        var members = s.Members;
        var picks = PickRandom(members.Count, count < 0 ? 1 : count, ctx.Shard.Random);
        // Resolve every pick before removing anything: removal moves members between positions.
        var popped = new byte[picks.Count][];
        for (int i = 0; i < picks.Count; i++) popped[i] = members[picks[i]];

        if (count < 0) ctx.Writer.WriteBulkString(popped[0]);
        else ctx.Writer.WriteSetHeader(popped.Length);

        // SPOP is random, so it is propagated as the deterministic SREM of what was actually popped.
        var srem = new ReadOnlyMemory<byte>[popped.Length + 2];
        srem[0] = "SREM"u8.ToArray();
        srem[1] = a[1];
        for (int i = 0; i < popped.Length; i++)
        {
            var m = popped[i];
            if (count >= 0) ctx.Writer.WriteBulkString(m);
            members.Remove(m);
            srem[i + 2] = m;
        }

        if (popped.Length > 0)
        {
            ctx.KeyModified(a[1].Span, popped.Length);
            ctx.Propagate(srem);
        }

        ctx.DeleteIfEmpty(a[1].Span, members.Count);
    }

    private static void SRandMember(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        long count = 1;
        bool hasCount = a.Length == 3;
        if (a.Length > 3)
        {
            ctx.Writer.WriteRaw(Errors.Syntax);
            return;
        }

        if (hasCount && !Args.ReadLong(ctx, a[2], out count)) return;
        if (!ctx.TryLookup<RedisSet>(a[1].Span, false, out _, out var s)) return;
        var members = s?.Members ?? new DataStructures.IndexedSet();
        var picks = PickRandom(members.Count, count, ctx.Shard.Random);
        if (!hasCount)
        {
            if (members.Count == 0) ctx.Writer.WriteNull();
            else ctx.Writer.WriteBulkString(members[picks[0]]);
            return;
        }

        ctx.Writer.WriteArrayHeader(picks.Count);
        foreach (var i in picks) ctx.Writer.WriteBulkString(members[i]);
    }

    private static bool TryCollect(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> keys, List<RedisSet?> sets)
    {
        foreach (var k in keys)
        {
            if (!ctx.TryLookup<RedisSet>(k.Span, false, out _, out var s)) return false;
            sets.Add(s);
        }

        return true;
    }

    private static HashSet<byte[]> Compute(List<RedisSet?> sets, Op op)
    {
        var result = new HashSet<byte[]>(ByteArrayComparer.Instance);
        switch (op)
        {
            case Op.Union:
                foreach (var s in sets)
                {
                    if (s is not null) result.UnionWith(s.Members);
                }

                break;

            case Op.Diff:
                if (sets[0] is null) break;
                result.UnionWith(sets[0]!.Members);
                for (int i = 1; i < sets.Count && result.Count > 0; i++)
                {
                    if (sets[i] is not null) result.ExceptWith(sets[i]!.Members);
                }

                break;

            case Op.Inter:
                if (sets.Any(s => s is null)) break;
                // Iterate the smallest set and probe the others: O(smallest × k), the classic optimisation.
                var ordered = sets.OrderBy(s => s!.Members.Count).ToList();
                foreach (var m in ordered[0]!.Members)
                {
                    bool all = true;
                    for (int i = 1; i < ordered.Count && all; i++) all = ordered[i]!.Members.Contains(m);
                    if (all) result.Add(m);
                }

                break;
        }

        return result;
    }

    private static void Algebra(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a, Op op, bool store)
    {
        var sets = new List<RedisSet?>();
        if (!TryCollect(ctx, a[(store ? 2 : 1)..], sets)) return;
        var result = Compute(sets, op);
        if (!store)
        {
            WriteSet(ctx, result);
            return;
        }

        var dest = a[1].Span;
        ctx.Db.Remove(dest, ctx.Now);
        if (result.Count > 0)
        {
            var s = new RedisSet();
            foreach (var m in result) s.Members.Add(m);
            ctx.Db.Add(dest.ToArray(), s);
        }

        ctx.KeyModified(dest);
        ctx.Writer.WriteInteger(result.Count);
    }

    private static void SInterCard(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!Args.TryLong(a[1], out long numKeys) || numKeys <= 0)
        {
            ctx.Writer.WriteError("ERR numkeys should be greater than 0");
            return;
        }

        if (numKeys > a.Length - 2)
        {
            ctx.Writer.WriteError("ERR Number of keys can't be greater than number of args");
            return;
        }

        long limit = 0;
        int rest = 2 + (int)numKeys;
        if (rest < a.Length)
        {
            if (rest + 2 != a.Length || !Args.Is(a[rest], "LIMIT"u8) || !Args.TryLong(a[rest + 1], out limit) || limit < 0)
            {
                ctx.Writer.WriteRaw(Errors.Syntax);
                return;
            }
        }

        var sets = new List<RedisSet?>();
        if (!TryCollect(ctx, a.Slice(2, (int)numKeys), sets)) return;
        long n = Compute(sets, Op.Inter).Count;
        ctx.Writer.WriteInteger(limit > 0 ? Math.Min(n, limit) : n);
    }

    private static void SMove(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!ctx.TryLookup<RedisSet>(a[1].Span, true, out _, out var src)) return;
        if (!ctx.TryLookup<RedisSet>(a[2].Span, true, out _, out _)) return;
        if (src is not null && a[1].Span.SequenceEqual(a[2].Span))
        {
            ctx.Writer.WriteInteger(src.Lookup.Contains(a[3].Span) ? 1 : 0);
            return;
        }

        if (src is null || !src.Lookup.Remove(a[3].Span))
        {
            ctx.Writer.WriteInteger(0);
            return;
        }

        ctx.DeleteIfEmpty(a[1].Span, src.Members.Count);
        var dst = ctx.GetOrCreate<RedisSet>(a[2].Span)!;
        if (!dst.Lookup.Contains(a[3].Span)) dst.Members.Add(Args.Copy(a[3]));
        ctx.KeyModified(a[1].Span);
        ctx.KeyModified(a[2].Span);
        ctx.Writer.WriteInteger(1);
    }

    private static void SScan(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!KeyCommands.TryParseScanOptions(ctx, a, 3, allowType: false, out var match, out _, out _)) return;
        if (!ctx.TryLookup<RedisSet>(a[1].Span, false, out _, out var s)) return;
        var items = s?.Members.Where(m => match is null || GlobMatcher.IsMatch(match, m)).ToList() ?? [];
        ctx.Writer.WriteArrayHeader(2);
        ctx.Writer.WriteBulkString("0"u8);
        ctx.Writer.WriteArrayHeader(items.Count);
        foreach (var m in items) ctx.Writer.WriteBulkString(m);
    }
}
