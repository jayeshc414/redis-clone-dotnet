using RedisClone.DataStructures;
using RedisClone.Protocol;
using RedisClone.Server;
using RedisClone.Storage;
using static RedisClone.Commands.CommandFlags;

namespace RedisClone.Commands;

/// <summary>
/// Blocking pops (BLPOP, BRPOP, BLMOVE, BRPOPLPUSH, BLMPOP, BZPOPMIN, BZPOPMAX, BZMPOP) and their
/// non-blocking multi-key forms (LMPOP, ZMPOP).
/// <para>
/// Each handler first tries to pop. If nothing is there it calls <see cref="CommandContext.Block"/>,
/// which parks the client; when a waited key changes, the shard re-runs the same handler in "serve"
/// mode (Redis 7 re-executes blocked commands the same way). A waited key of the wrong type is an error
/// when the command first runs, but in serve mode it just means "keep waiting", as in Redis.
/// </para>
/// <para>
/// Whatever was popped is propagated as the equivalent non-blocking command (LPOP, LMOVE, ZPOPMIN...):
/// replaying "BLPOP a b 0" on a replica could block, or pop from a different key.
/// </para>
/// </summary>
public static class BlockingCommands
{
    private static readonly byte[] LPop = "LPOP"u8.ToArray(), RPop = "RPOP"u8.ToArray(), LMoveName = "LMOVE"u8.ToArray();
    private static readonly byte[] ZPopMin = "ZPOPMIN"u8.ToArray(), ZPopMax = "ZPOPMAX"u8.ToArray();
    private static readonly byte[] Left = "LEFT"u8.ToArray(), Right = "RIGHT"u8.ToArray();

    public static void Register(CommandTable t)
    {
        t.Add("blpop", -3, Write, 1, -2, 1, (c, a) => BPop(c, a, left: true));
        t.Add("brpop", -3, Write, 1, -2, 1, (c, a) => BPop(c, a, left: false));
        t.Add("blmove", 6, Write, 1, 2, 1, BLMove);
        t.Add("brpoplpush", 4, Write, 1, 2, 1, BRPopLPush);
        t.Add("lmpop", -4, Write, 0, 0, 0, (c, a) => LMPop(c, a, first: 1, blocking: false));
        t.Add("blmpop", -5, Write, 0, 0, 0, (c, a) => LMPop(c, a, first: 2, blocking: true));
        t.Add("bzpopmin", -3, Write | Fast, 1, -2, 1, (c, a) => BZPop(c, a, max: false));
        t.Add("bzpopmax", -3, Write | Fast, 1, -2, 1, (c, a) => BZPop(c, a, max: true));
        t.Add("zmpop", -4, Write, 0, 0, 0, (c, a) => ZMPop(c, a, first: 1, blocking: false));
        t.Add("bzmpop", -5, Write, 0, 0, 0, (c, a) => ZMPop(c, a, first: 2, blocking: true));
        t.Find("lmpop"u8)!.KeyFinder = CommandDef.NumKeys(1);
        t.Find("blmpop"u8)!.KeyFinder = CommandDef.NumKeys(2);
        t.Find("zmpop"u8)!.KeyFinder = CommandDef.NumKeys(1);
        t.Find("bzmpop"u8)!.KeyFinder = CommandDef.NumKeys(2);
    }

    /// <summary>Seconds (fractions allowed) → milliseconds; 0 = forever. Writes Redis' errors.</summary>
    public static bool TryTimeout(CommandContext ctx, ReadOnlyMemory<byte> arg, out long ms)
    {
        ms = 0;
        if (!Args.TryDouble(arg, out double seconds) || double.IsNaN(seconds))
        {
            ctx.Writer.WriteError("ERR timeout is not a float or out of range");
            return false;
        }

        if (seconds < 0)
        {
            ctx.Writer.WriteError("ERR timeout is negative");
            return false;
        }

        // Redis 7.2+ (7.0 said "negative" here, after its long long conversion overflowed).
        if (double.IsInfinity(seconds) || seconds * 1000 >= long.MaxValue / 2)
        {
            ctx.Writer.WriteError("ERR timeout is out of range");
            return false;
        }

        ms = (long)(seconds * 1000);
        return true;
    }

    // ------------------------------------------------------------------ lists

    /// <summary>
    /// Index of the first key holding a non-empty value of type <typeparamref name="T"/>; -1 if none;
    /// -2 if WRONGTYPE was written (outside serve mode).
    /// </summary>
    private static int FindFirst<T>(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> keys, out T? value) where T : RedisObject
    {
        value = null;
        for (int i = 0; i < keys.Length; i++)
        {
            var e = ctx.LookupWrite(keys[i].Span);
            if (e is null) continue;
            if (e.Value is T t)
            {
                value = t;
                return i;
            }

            if (ctx.Serving) continue;
            ctx.Writer.WriteRaw(Errors.WrongType);
            return -2;
        }

        return -1;
    }

    private static void BPop(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a, bool left)
    {
        if (!TryTimeout(ctx, a[^1], out long timeout)) return;
        var keys = a[1..^1];
        int i = FindFirst<RedisList>(ctx, keys, out var list);
        if (i == -2) return;
        if (i < 0)
        {
            ctx.Block(a, keys, timeout, BlockedNullReply.Array);
            return;
        }

        var key = keys[i];
        var value = left ? list!.Items.PopFront() : list!.Items.PopBack();
        ctx.KeyModified(key.Span);
        ctx.DeleteIfEmpty(key.Span, list.Items.Count);
        ctx.Writer.WriteArrayHeader(2);
        ctx.Writer.WriteBulkString(key.Span);
        ctx.Writer.WriteBulkString(value);
        ctx.Propagate(left ? LPop : RPop, key.ToArray());
    }

    private static void BLMove(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        bool? from = Side(a[3]), to = Side(a[4]);
        if (from is null || to is null)
        {
            ctx.Writer.WriteRaw(Errors.Syntax);
            return;
        }

        if (!TryTimeout(ctx, a[5], out long timeout)) return;
        MoveOrBlock(ctx, a, a[1], a[2], from.Value, to.Value, timeout);
    }

    private static void BRPopLPush(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!TryTimeout(ctx, a[3], out long timeout)) return;
        MoveOrBlock(ctx, a, a[1], a[2], fromLeft: false, toLeft: true, timeout);
    }

    private static bool? Side(ReadOnlyMemory<byte> arg) => Args.Is(arg, "LEFT"u8) ? true : Args.Is(arg, "RIGHT"u8) ? false : null;

    private static void MoveOrBlock(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a, ReadOnlyMemory<byte> src, ReadOnlyMemory<byte> dst, bool fromLeft, bool toLeft, long timeout)
    {
        var source = ctx.LookupWrite(src.Span);
        if (source is not null && source.Value is not RedisList)
        {
            if (ctx.Serving) ctx.WouldBlock = true;
            else ctx.Writer.WriteRaw(Errors.WrongType);
            return;
        }

        if (source is null)
        {
            ctx.Block(a, a.Slice(1, 1), timeout, BlockedNullReply.Bulk);
            return;
        }

        // The destination is checked only once there is something to move: even a client that waited
        // gets WRONGTYPE then, and the element stays where it was.
        if (ctx.LookupWrite(dst.Span) is { Value: not RedisList })
        {
            ctx.Writer.WriteRaw(Errors.WrongType);
            return;
        }

        var list = (RedisList)source.Value;
        var value = fromLeft ? list.Items.PopFront() : list.Items.PopBack();
        ctx.KeyModified(src.Span);
        ctx.DeleteIfEmpty(src.Span, list.Items.Count);
        var target = ctx.GetOrCreate<RedisList>(dst.Span)!;
        if (toLeft) target.Items.PushFront(value);
        else target.Items.PushBack(value);
        ctx.KeyModified(dst.Span);
        ctx.Writer.WriteBulkString(value);
        ctx.Propagate(LMoveName, src.ToArray(), dst.ToArray(), fromLeft ? Left : Right, toLeft ? Left : Right);
    }

    /// <summary>Parses "numkeys key... WHERE [COUNT n]" (LMPOP / ZMPOP family).</summary>
    private static bool ParseMPop(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a, int numKeysAt, ReadOnlySpan<byte> first, ReadOnlySpan<byte> second,
        out int keyCount, out bool isFirst, out long count)
    {
        keyCount = 0;
        isFirst = false;
        count = 1;
        if (!Args.TryLong(a[numKeysAt], out long n) || n <= 0 || n > int.MaxValue)
        {
            ctx.Writer.WriteError("ERR numkeys should be greater than 0");
            return false;
        }

        int whereAt = numKeysAt + 1 + (int)Math.Min(n, a.Length);
        if (whereAt >= a.Length)
        {
            ctx.Writer.WriteRaw(Errors.Syntax);
            return false;
        }

        keyCount = (int)n;
        if (Args.Is(a[whereAt], first)) isFirst = true;
        else if (!Args.Is(a[whereAt], second))
        {
            ctx.Writer.WriteRaw(Errors.Syntax);
            return false;
        }

        int rest = a.Length - whereAt - 1;
        if (rest == 0) return true;
        if (rest != 2 || !Args.Is(a[whereAt + 1], "COUNT"u8))
        {
            ctx.Writer.WriteRaw(Errors.Syntax);
            return false;
        }

        if (!Args.TryLong(a[whereAt + 2], out count) || count <= 0)
        {
            ctx.Writer.WriteError("ERR count should be greater than 0");
            return false;
        }

        return true;
    }

    private static void LMPop(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a, int first, bool blocking)
    {
        long timeout = 0;
        if (blocking && !TryTimeout(ctx, a[1], out timeout)) return;
        if (!ParseMPop(ctx, a, first, "LEFT"u8, "RIGHT"u8, out int n, out bool left, out long count)) return;
        var keys = a.Slice(first + 1, n);
        int i = FindFirst<RedisList>(ctx, keys, out var list);
        if (i == -2) return;
        if (i < 0)
        {
            if (blocking) ctx.Block(a, keys, timeout, BlockedNullReply.Array);
            else ctx.Writer.WriteNullArray();
            return;
        }

        var key = keys[i];
        int take = (int)Math.Min(count, list!.Items.Count);
        var w = ctx.Writer;
        w.WriteArrayHeader(2);
        w.WriteBulkString(key.Span);
        w.WriteArrayHeader(take);
        for (int k = 0; k < take; k++) w.WriteBulkString(left ? list.Items.PopFront() : list.Items.PopBack());
        ctx.KeyModified(key.Span, take);
        ctx.DeleteIfEmpty(key.Span, list.Items.Count);
        ctx.Propagate(left ? LPop : RPop, key.ToArray(), System.Text.Encoding.ASCII.GetBytes(take.ToString(System.Globalization.CultureInfo.InvariantCulture)));
    }

    // ------------------------------------------------------------------ sorted sets

    private static void BZPop(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a, bool max)
    {
        if (!TryTimeout(ctx, a[^1], out long timeout)) return;
        var keys = a[1..^1];
        int i = FindFirst<RedisSortedSet>(ctx, keys, out var z);
        if (i == -2) return;
        if (i < 0)
        {
            ctx.Block(a, keys, timeout, BlockedNullReply.Array);
            return;
        }

        var key = keys[i];
        var node = (max ? z!.List.Last : z!.List.First)!;
        var member = node.Member;
        double score = node.Score;
        z.Remove(member);
        ctx.KeyModified(key.Span);
        ctx.DeleteIfEmpty(key.Span, z.Count);
        var w = ctx.Writer;
        w.WriteArrayHeader(3);
        w.WriteBulkString(key.Span);
        w.WriteBulkString(member);
        w.WriteDouble(score);
        ctx.Propagate(max ? ZPopMax : ZPopMin, key.ToArray());
    }

    private static void ZMPop(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a, int first, bool blocking)
    {
        long timeout = 0;
        if (blocking && !TryTimeout(ctx, a[1], out timeout)) return;
        if (!ParseMPop(ctx, a, first, "MIN"u8, "MAX"u8, out int n, out bool min, out long count)) return;
        var keys = a.Slice(first + 1, n);
        int i = FindFirst<RedisSortedSet>(ctx, keys, out var z);
        if (i == -2) return;
        if (i < 0)
        {
            if (blocking) ctx.Block(a, keys, timeout, BlockedNullReply.Array);
            else ctx.Writer.WriteNullArray();
            return;
        }

        var key = keys[i];
        var popped = new List<SkipList.Node>();
        while (popped.Count < count && (min ? z!.List.First : z!.List.Last) is { } node)
        {
            popped.Add(node);
            z.Remove(node.Member);
        }

        var w = ctx.Writer;
        w.WriteArrayHeader(2);
        w.WriteBulkString(key.Span);
        w.WriteArrayHeader(popped.Count);
        foreach (var node in popped)
        {
            w.WriteArrayHeader(2);
            w.WriteBulkString(node.Member);
            w.WriteDouble(node.Score);
        }

        ctx.KeyModified(key.Span, popped.Count);
        ctx.DeleteIfEmpty(key.Span, z!.Count);
        ctx.Propagate(min ? ZPopMin : ZPopMax, key.ToArray(), System.Text.Encoding.ASCII.GetBytes(popped.Count.ToString(System.Globalization.CultureInfo.InvariantCulture)));
    }
}
