using RedisClone.Protocol;
using RedisClone.Storage;
using static RedisClone.Commands.CommandFlags;

namespace RedisClone.Commands;

public static class HashCommands
{
    public static void Register(CommandTable t)
    {
        t.Add("hset", -4, Write | Fast, 1, 1, 1, (c, a) => HSet(c, a, multi: false));
        t.Add("hmset", -4, Write | Fast, 1, 1, 1, (c, a) => HSet(c, a, multi: true));
        t.Add("hsetnx", 4, Write | Fast, 1, 1, 1, HSetNx);
        t.Add("hget", 3, ReadOnly | Fast, 1, 1, 1, HGet);
        t.Add("hmget", -3, ReadOnly | Fast, 1, 1, 1, HMGet);
        t.Add("hdel", -3, Write | Fast, 1, 1, 1, HDel);
        t.Add("hlen", 2, ReadOnly | Fast, 1, 1, 1, (c, a) => { if (c.TryLookup<RedisHash>(a[1].Span, false, out _, out var h)) c.Writer.WriteInteger(h?.Fields.Count ?? 0); });
        t.Add("hexists", 3, ReadOnly | Fast, 1, 1, 1, (c, a) => { if (c.TryLookup<RedisHash>(a[1].Span, false, out _, out var h)) c.Writer.WriteInteger(h is not null && h.Lookup.ContainsKey(a[2].Span) ? 1 : 0); });
        t.Add("hstrlen", 3, ReadOnly | Fast, 1, 1, 1, (c, a) => { if (c.TryLookup<RedisHash>(a[1].Span, false, out _, out var h)) c.Writer.WriteInteger(h is not null && h.Lookup.TryGetValue(a[2].Span, out var v) ? v.Length : 0); });
        t.Add("hgetall", 2, ReadOnly, 1, 1, 1, (c, a) => Dump(c, a, keys: true, values: true));
        t.Add("hkeys", 2, ReadOnly, 1, 1, 1, (c, a) => Dump(c, a, keys: true, values: false));
        t.Add("hvals", 2, ReadOnly, 1, 1, 1, (c, a) => Dump(c, a, keys: false, values: true));
        t.Add("hincrby", 4, Write | Fast, 1, 1, 1, HIncrBy);
        t.Add("hincrbyfloat", 4, Write | Fast, 1, 1, 1, HIncrByFloat);
        t.Add("hscan", -3, ReadOnly, 1, 1, 1, HScan);
        t.Add("hrandfield", -2, ReadOnly, 1, 1, 1, HRandField);
    }

    private static void HSet(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a, bool multi)
    {
        if (a.Length % 2 != 0)
        {
            ctx.Writer.WriteError(Errors.WrongArgs(ctx.Command.Name));
            return;
        }

        var h = ctx.GetOrCreate<RedisHash>(a[1].Span);
        if (h is null) return;
        int added = 0;
        for (int i = 2; i < a.Length; i += 2)
        {
            var value = Args.Copy(a[i + 1]);
            // Overwrite through the alternate lookup to avoid copying the field name when it exists.
            if (h.Lookup.TryGetValue(a[i].Span, out var existingKey, out _)) h.Fields[existingKey] = value;
            else
            {
                h.Fields[Args.Copy(a[i])] = value;
                added++;
            }
        }

        ctx.KeyModified(a[1].Span);
        if (multi) ctx.Writer.WriteOk();
        else ctx.Writer.WriteInteger(added);
    }

    private static void HSetNx(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!ctx.TryLookup<RedisHash>(a[1].Span, true, out _, out var existing)) return;
        if (existing is not null && existing.Lookup.ContainsKey(a[2].Span))
        {
            ctx.Writer.WriteInteger(0);
            return;
        }

        var h = existing ?? ctx.GetOrCreate<RedisHash>(a[1].Span)!;
        h.Fields[Args.Copy(a[2])] = Args.Copy(a[3]);
        ctx.KeyModified(a[1].Span);
        ctx.Writer.WriteInteger(1);
    }

    private static void HGet(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!ctx.TryLookup<RedisHash>(a[1].Span, false, out _, out var h)) return;
        if (h is not null && h.Lookup.TryGetValue(a[2].Span, out var v)) ctx.Writer.WriteBulkString(v);
        else ctx.Writer.WriteNull();
    }

    private static void HMGet(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!ctx.TryLookup<RedisHash>(a[1].Span, false, out _, out var h)) return;
        ctx.Writer.WriteArrayHeader(a.Length - 2);
        for (int i = 2; i < a.Length; i++)
        {
            if (h is not null && h.Lookup.TryGetValue(a[i].Span, out var v)) ctx.Writer.WriteBulkString(v);
            else ctx.Writer.WriteNull();
        }
    }

    private static void HDel(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!ctx.TryLookup<RedisHash>(a[1].Span, true, out _, out var h)) return;
        int removed = 0;
        if (h is not null)
        {
            for (int i = 2; i < a.Length; i++)
            {
                if (h.Lookup.Remove(a[i].Span)) removed++;
            }

            if (removed > 0) ctx.KeyModified(a[1].Span, removed);
            ctx.DeleteIfEmpty(a[1].Span, h.Fields.Count);
        }

        ctx.Writer.WriteInteger(removed);
    }

    private static void Dump(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a, bool keys, bool values)
    {
        if (!ctx.TryLookup<RedisHash>(a[1].Span, false, out _, out var h)) return;
        var w = ctx.Writer;
        int n = h?.Fields.Count ?? 0;
        if (keys && values) w.WriteMapHeader(n);
        else w.WriteArrayHeader(n);
        if (h is null) return;
        foreach (var kv in h.Fields)
        {
            if (keys) w.WriteBulkString(kv.Key);
            if (values) w.WriteBulkString(kv.Value);
        }
    }

    private static void HIncrBy(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!Args.ReadLong(ctx, a[3], out long delta)) return;
        if (!ctx.TryLookup<RedisHash>(a[1].Span, true, out _, out var existing)) return;
        long current = 0;
        if (existing is not null && existing.Lookup.TryGetValue(a[2].Span, out var raw) && !RespParsing.TryParseInt64(raw, out current))
        {
            ctx.Writer.WriteError("ERR hash value is not an integer");
            return;
        }

        if ((delta > 0 && current > long.MaxValue - delta) || (delta < 0 && current < long.MinValue - delta))
        {
            ctx.Writer.WriteRaw(Errors.Overflow);
            return;
        }

        long result = current + delta;
        var h = existing ?? ctx.GetOrCreate<RedisHash>(a[1].Span)!;
        SetField(h, a[2], System.Text.Encoding.ASCII.GetBytes(result.ToString(System.Globalization.CultureInfo.InvariantCulture)));
        ctx.KeyModified(a[1].Span);
        ctx.Writer.WriteInteger(result);
    }

    private static void HIncrByFloat(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!Args.TryDouble(a[3], out double delta))
        {
            ctx.Writer.WriteRaw(Errors.NotFloat);
            return;
        }

        if (!ctx.TryLookup<RedisHash>(a[1].Span, true, out _, out var existing)) return;
        double current = 0;
        if (existing is not null && existing.Lookup.TryGetValue(a[2].Span, out var raw) && !RespReader.TryParseDouble(raw, out current))
        {
            ctx.Writer.WriteError("ERR hash value is not a float");
            return;
        }

        double result = current + delta;
        if (double.IsNaN(result) || double.IsInfinity(result))
        {
            ctx.Writer.WriteRaw(Errors.NaNOrInfinity);
            return;
        }

        Span<byte> buf = stackalloc byte[32];
        var bytes = buf[..RespWriter.FormatDouble(result, buf)].ToArray();
        var h = existing ?? ctx.GetOrCreate<RedisHash>(a[1].Span)!;
        SetField(h, a[2], bytes);
        ctx.KeyModified(a[1].Span);
        ctx.Writer.WriteBulkString(bytes);
        ctx.Propagate("HSET"u8.ToArray(), a[1], a[2], bytes);
    }

    private static void SetField(RedisHash h, ReadOnlyMemory<byte> field, byte[] value)
    {
        if (h.Lookup.TryGetValue(field.Span, out var key, out _)) h.Fields[key] = value;
        else h.Fields[Args.Copy(field)] = value;
    }

    /// <summary>
    /// Returns everything with cursor 0, which is legal: COUNT is only a hint and Redis does the same for
    /// small (listpack-encoded) collections. A stable incremental cursor over a .NET Dictionary would need
    /// the same table machinery as <see cref="KeyTable"/>.
    /// </summary>
    private static void HScan(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!KeyCommands.TryParseScanOptions(ctx, a, 3, allowType: false, out var match, out _, out _)) return;
        if (!ctx.TryLookup<RedisHash>(a[1].Span, false, out _, out var h)) return;
        var items = new List<(byte[], byte[])>();
        if (h is not null)
        {
            foreach (var kv in h.Fields)
            {
                if (match is null || GlobMatcher.IsMatch(match, kv.Key)) items.Add((kv.Key, kv.Value));
            }
        }

        ctx.Writer.WriteArrayHeader(2);
        ctx.Writer.WriteBulkString("0"u8);
        ctx.Writer.WriteArrayHeader(items.Count * 2);
        foreach (var (k, v) in items)
        {
            ctx.Writer.WriteBulkString(k);
            ctx.Writer.WriteBulkString(v);
        }
    }

    private static void HRandField(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        long count = 1;
        bool withValues = false, hasCount = a.Length >= 3;
        if (hasCount && !Args.ReadLong(ctx, a[2], out count)) return;
        if (a.Length == 4)
        {
            if (!Args.Is(a[3], "WITHVALUES"u8))
            {
                ctx.Writer.WriteRaw(Errors.Syntax);
                return;
            }

            withValues = true;
        }
        else if (a.Length > 4)
        {
            ctx.Writer.WriteRaw(Errors.Syntax);
            return;
        }

        if (!ctx.TryLookup<RedisHash>(a[1].Span, false, out _, out var h)) return;
        var fields = h?.Fields.ToArray() ?? [];
        var picks = SetCommands.PickRandom(fields.Length, count, ctx.Shard.Random);
        if (!hasCount)
        {
            if (fields.Length == 0) ctx.Writer.WriteNull();
            else ctx.Writer.WriteBulkString(fields[picks[0]].Key);
            return;
        }

        if (withValues && ctx.Writer.IsResp3) ctx.Writer.WriteArrayHeader(picks.Count);
        else ctx.Writer.WriteArrayHeader(picks.Count * (withValues ? 2 : 1));
        foreach (int i in picks)
        {
            if (withValues && ctx.Writer.IsResp3) ctx.Writer.WriteArrayHeader(2);
            ctx.Writer.WriteBulkString(fields[i].Key);
            if (withValues) ctx.Writer.WriteBulkString(fields[i].Value);
        }
    }
}
