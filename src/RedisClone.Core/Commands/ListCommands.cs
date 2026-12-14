using RedisClone.Storage;
using static RedisClone.Commands.CommandFlags;

namespace RedisClone.Commands;

public static class ListCommands
{
    public static void Register(CommandTable t)
    {
        t.Add("lpush", -3, Write | Fast, 1, 1, 1, (c, a) => Push(c, a, left: true, onlyIfExists: false));
        t.Add("rpush", -3, Write | Fast, 1, 1, 1, (c, a) => Push(c, a, left: false, onlyIfExists: false));
        t.Add("lpushx", -3, Write | Fast, 1, 1, 1, (c, a) => Push(c, a, left: true, onlyIfExists: true));
        t.Add("rpushx", -3, Write | Fast, 1, 1, 1, (c, a) => Push(c, a, left: false, onlyIfExists: true));
        t.Add("lpop", -2, Write | Fast, 1, 1, 1, (c, a) => Pop(c, a, left: true));
        t.Add("rpop", -2, Write | Fast, 1, 1, 1, (c, a) => Pop(c, a, left: false));
        t.Add("llen", 2, ReadOnly | Fast, 1, 1, 1, LLen);
        t.Add("lindex", 3, ReadOnly, 1, 1, 1, LIndex);
        t.Add("lset", 4, Write, 1, 1, 1, LSet);
        t.Add("lrange", 4, ReadOnly, 1, 1, 1, LRange);
        t.Add("ltrim", 4, Write, 1, 1, 1, LTrim);
        t.Add("lrem", 4, Write, 1, 1, 1, LRem);
        t.Add("linsert", 5, Write, 1, 1, 1, LInsert);
        t.Add("lpos", -3, ReadOnly, 1, 1, 1, LPos);
        t.Add("lmove", 5, Write, 1, 2, 1, LMove);
        t.Add("rpoplpush", 3, Write, 1, 2, 1, (c, a) => Move(c, a[1], a[2], fromLeft: false, toLeft: true));
    }

    private static void Push(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a, bool left, bool onlyIfExists)
    {
        RedisList? list;
        if (onlyIfExists)
        {
            if (!ctx.TryLookup(a[1].Span, true, out _, out list)) return;
            if (list is null)
            {
                ctx.Writer.WriteInteger(0);
                return;
            }
        }
        else
        {
            list = ctx.GetOrCreate<RedisList>(a[1].Span);
            if (list is null) return;
        }

        for (int i = 2; i < a.Length; i++)
        {
            var v = Args.Copy(a[i]);
            if (left) list.Items.PushFront(v);
            else list.Items.PushBack(v);
        }

        ctx.KeyModified(a[1].Span, a.Length - 2);
        ctx.Writer.WriteInteger(list.Items.Count);
    }

    private static void Pop(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a, bool left)
    {
        if (a.Length > 3)
        {
            ctx.Writer.WriteRaw(Errors.Syntax);
            return;
        }

        long count = -1;
        if (a.Length == 3)
        {
            if (!Args.TryLong(a[2], out count) || count < 0)
            {
                ctx.Writer.WriteError("ERR value is out of range, must be positive");
                return;
            }
        }

        if (!ctx.TryLookup<RedisList>(a[1].Span, true, out _, out var list)) return;
        if (list is null)
        {
            if (count >= 0) ctx.Writer.WriteNullArray();
            else ctx.Writer.WriteNull();
            return;
        }

        var items = list.Items;
        if (count < 0)
        {
            ctx.Writer.WriteBulkString(left ? items.PopFront() : items.PopBack());
            ctx.KeyModified(a[1].Span);
        }
        else
        {
            int n = (int)Math.Min(count, items.Count);
            ctx.Writer.WriteArrayHeader(n);
            for (int i = 0; i < n; i++) ctx.Writer.WriteBulkString(left ? items.PopFront() : items.PopBack());
            if (n > 0) ctx.KeyModified(a[1].Span, n);
        }

        ctx.DeleteIfEmpty(a[1].Span, items.Count);
    }

    private static void LLen(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!ctx.TryLookup<RedisList>(a[1].Span, false, out _, out var list)) return;
        ctx.Writer.WriteInteger(list?.Items.Count ?? 0);
    }

    private static void LIndex(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!Args.ReadLong(ctx, a[2], out long index)) return;
        if (!ctx.TryLookup<RedisList>(a[1].Span, false, out _, out var list)) return;
        if (list is null)
        {
            ctx.Writer.WriteNull();
            return;
        }

        if (index < 0) index += list.Items.Count;
        if (index < 0 || index >= list.Items.Count) ctx.Writer.WriteNull();
        else ctx.Writer.WriteBulkString(list.Items[(int)index]);
    }

    private static void LSet(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!Args.ReadLong(ctx, a[2], out long index)) return;
        if (!ctx.TryLookup<RedisList>(a[1].Span, true, out _, out var list)) return;
        if (list is null)
        {
            ctx.Writer.WriteRaw(Errors.NoSuchKey);
            return;
        }

        if (index < 0) index += list.Items.Count;
        if (index < 0 || index >= list.Items.Count)
        {
            ctx.Writer.WriteRaw(Errors.IndexOutOfRange);
            return;
        }

        list.Items[(int)index] = Args.Copy(a[3]);
        ctx.KeyModified(a[1].Span);
        ctx.Writer.WriteOk();
    }

    private static void LRange(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!Args.ReadLong(ctx, a[2], out long start) || !Args.ReadLong(ctx, a[3], out long end)) return;
        if (!ctx.TryLookup<RedisList>(a[1].Span, false, out _, out var list)) return;
        if (list is null || !Ranges.Normalize(start, end, list.Items.Count, out start, out end))
        {
            ctx.Writer.WriteEmptyArray();
            return;
        }

        ctx.Writer.WriteArrayHeader((int)(end - start + 1));
        for (long i = start; i <= end; i++) ctx.Writer.WriteBulkString(list.Items[(int)i]);
    }

    private static void LTrim(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!Args.ReadLong(ctx, a[2], out long start) || !Args.ReadLong(ctx, a[3], out long end)) return;
        if (!ctx.TryLookup<RedisList>(a[1].Span, true, out _, out var list)) return;
        if (list is not null)
        {
            if (Ranges.Normalize(start, end, list.Items.Count, out start, out end)) list.Items.Trim((int)start, (int)end);
            else list.Items.Clear();
            ctx.KeyModified(a[1].Span);
            ctx.DeleteIfEmpty(a[1].Span, list.Items.Count);
        }

        ctx.Writer.WriteOk();
    }

    private static void LRem(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!Args.ReadLong(ctx, a[2], out long count)) return;
        if (!ctx.TryLookup<RedisList>(a[1].Span, true, out _, out var list)) return;
        if (list is null)
        {
            ctx.Writer.WriteInteger(0);
            return;
        }

        var items = list.Items;
        var target = a[3].Span;
        long limit = count == 0 ? long.MaxValue : Math.Abs(count);
        int removed = 0;
        if (count >= 0)
        {
            for (int i = 0; i < items.Count && removed < limit;)
            {
                if (items[i].AsSpan().SequenceEqual(target))
                {
                    items.RemoveAt(i);
                    removed++;
                }
                else
                {
                    i++;
                }
            }
        }
        else
        {
            for (int i = items.Count - 1; i >= 0 && removed < limit; i--)
            {
                if (items[i].AsSpan().SequenceEqual(target))
                {
                    items.RemoveAt(i);
                    removed++;
                }
            }
        }

        if (removed > 0) ctx.KeyModified(a[1].Span, removed);
        ctx.DeleteIfEmpty(a[1].Span, items.Count);
        ctx.Writer.WriteInteger(removed);
    }

    private static void LInsert(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        bool before;
        if (Args.Is(a[2], "BEFORE"u8)) before = true;
        else if (Args.Is(a[2], "AFTER"u8)) before = false;
        else
        {
            ctx.Writer.WriteRaw(Errors.Syntax);
            return;
        }

        if (!ctx.TryLookup<RedisList>(a[1].Span, true, out _, out var list)) return;
        if (list is null)
        {
            ctx.Writer.WriteInteger(0);
            return;
        }

        var items = list.Items;
        for (int i = 0; i < items.Count; i++)
        {
            if (items[i].AsSpan().SequenceEqual(a[3].Span))
            {
                items.Insert(before ? i : i + 1, Args.Copy(a[4]));
                ctx.KeyModified(a[1].Span);
                ctx.Writer.WriteInteger(items.Count);
                return;
            }
        }

        ctx.Writer.WriteInteger(-1);
    }

    private static void LPos(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        long rank = 1, count = -1, maxLen = 0;
        for (int i = 3; i < a.Length; i++)
        {
            if (i + 1 >= a.Length)
            {
                ctx.Writer.WriteRaw(Errors.Syntax);
                return;
            }

            if (Args.Is(a[i], "RANK"u8))
            {
                if (!Args.ReadLong(ctx, a[++i], out rank)) return;
                if (rank == 0 || rank == long.MinValue)
                {
                    ctx.Writer.WriteError("ERR RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative to start from the end of the list");
                    return;
                }
            }
            else if (Args.Is(a[i], "COUNT"u8))
            {
                if (!Args.ReadLong(ctx, a[++i], out count)) return;
                if (count < 0)
                {
                    ctx.Writer.WriteError("ERR COUNT can't be negative");
                    return;
                }
            }
            else if (Args.Is(a[i], "MAXLEN"u8))
            {
                if (!Args.ReadLong(ctx, a[++i], out maxLen)) return;
                if (maxLen < 0)
                {
                    ctx.Writer.WriteError("ERR MAXLEN can't be negative");
                    return;
                }
            }
            else
            {
                ctx.Writer.WriteRaw(Errors.Syntax);
                return;
            }
        }

        if (!ctx.TryLookup<RedisList>(a[1].Span, false, out _, out var list)) return;
        var matches = new List<long>();
        if (list is not null)
        {
            var items = list.Items;
            int n = items.Count;
            long skip = Math.Abs(rank) - 1;
            long want = count < 0 ? 1 : count == 0 ? long.MaxValue : count;
            for (int step = 0; step < n && (maxLen == 0 || step < maxLen) && matches.Count < want; step++)
            {
                int idx = rank > 0 ? step : n - 1 - step;
                if (!items[idx].AsSpan().SequenceEqual(a[2].Span)) continue;
                if (skip > 0)
                {
                    skip--;
                    continue;
                }

                matches.Add(idx);
            }
        }

        if (count < 0)
        {
            if (matches.Count == 0) ctx.Writer.WriteNull();
            else ctx.Writer.WriteInteger(matches[0]);
            return;
        }

        ctx.Writer.WriteArrayHeader(matches.Count);
        foreach (var m in matches) ctx.Writer.WriteInteger(m);
    }

    private static void LMove(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        bool? from = Side(a[3]), to = Side(a[4]);
        if (from is null || to is null)
        {
            ctx.Writer.WriteRaw(Errors.Syntax);
            return;
        }

        Move(ctx, a[1], a[2], from.Value, to.Value);
    }

    private static bool? Side(ReadOnlyMemory<byte> arg) => Args.Is(arg, "LEFT"u8) ? true : Args.Is(arg, "RIGHT"u8) ? false : null;

    private static void Move(CommandContext ctx, ReadOnlyMemory<byte> src, ReadOnlyMemory<byte> dst, bool fromLeft, bool toLeft)
    {
        if (!ctx.TryLookup<RedisList>(src.Span, true, out _, out var source)) return;
        if (source is null)
        {
            ctx.Writer.WriteNull();
            return;
        }

        // Type-check the destination before mutating anything.
        if (ctx.LookupWrite(dst.Span) is { Value: not RedisList })
        {
            ctx.Writer.WriteRaw(Errors.WrongType);
            return;
        }

        var value = fromLeft ? source.Items.PopFront() : source.Items.PopBack();
        var target = ctx.GetOrCreate<RedisList>(dst.Span)!;
        if (toLeft) target.Items.PushFront(value);
        else target.Items.PushBack(value);
        ctx.KeyModified(src.Span);
        ctx.KeyModified(dst.Span);
        ctx.DeleteIfEmpty(src.Span, source.Items.Count);
        ctx.Writer.WriteBulkString(value);
    }
}
