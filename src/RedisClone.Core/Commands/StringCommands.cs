using System.Globalization;
using System.Text;
using RedisClone.Protocol;
using RedisClone.Storage;
using static RedisClone.Commands.CommandFlags;

namespace RedisClone.Commands;

/// <summary>String commands. Values written to the keyspace are always copied out of the network buffer.</summary>
public static class StringCommands
{
    public static void Register(CommandTable t)
    {
        t.Add("get", 2, ReadOnly | Fast, 1, 1, 1, Get);
        t.Add("set", -3, Write, 1, 1, 1, Set);
        t.Add("setnx", 3, Write | Fast, 1, 1, 1, SetNx);
        t.Add("setex", 4, Write, 1, 1, 1, (c, a) => SetWithTtl(c, a, 1000));
        t.Add("psetex", 4, Write, 1, 1, 1, (c, a) => SetWithTtl(c, a, 1));
        t.Add("getset", 3, Write | Fast, 1, 1, 1, GetSet);
        t.Add("getdel", 2, Write | Fast, 1, 1, 1, GetDel);
        t.Add("getex", -2, Write | Fast, 1, 1, 1, GetEx);
        t.Add("mget", -2, ReadOnly | Fast, 1, -1, 1, MGet);
        t.Add("mset", -3, Write, 1, -1, 2, MSet);
        t.Add("msetnx", -3, Write, 1, -1, 2, MSetNx);
        t.Add("incr", 2, Write | Fast, 1, 1, 1, (c, a) => IncrBy(c, a[1], 1));
        t.Add("decr", 2, Write | Fast, 1, 1, 1, (c, a) => IncrBy(c, a[1], -1));
        t.Add("incrby", 3, Write | Fast, 1, 1, 1, (c, a) => { if (Args.ReadLong(c, a[2], out long d)) IncrBy(c, a[1], d); });
        t.Add("decrby", 3, Write | Fast, 1, 1, 1, DecrBy);
        t.Add("incrbyfloat", 3, Write | Fast, 1, 1, 1, IncrByFloat);
        t.Add("append", 3, Write, 1, 1, 1, Append);
        t.Add("strlen", 2, ReadOnly | Fast, 1, 1, 1, StrLen);
        t.Add("getrange", 4, ReadOnly, 1, 1, 1, GetRange);
        t.Add("substr", 4, ReadOnly, 1, 1, 1, GetRange);
        t.Add("setrange", 4, Write, 1, 1, 1, SetRange);
    }

    private static readonly byte[] SetName = "SET"u8.ToArray();
    private static readonly byte[] PxAt = "PXAT"u8.ToArray();
    private static readonly byte[] KeepTtl = "KEEPTTL"u8.ToArray();

    internal static void WriteValue(RespWriter w, RedisString s)
    {
        Span<byte> scratch = stackalloc byte[20];
        w.WriteBulkString(s.AsSpan(scratch));
    }

    internal static ReadOnlyMemory<byte> Ms(long value) => Encoding.ASCII.GetBytes(value.ToString(CultureInfo.InvariantCulture));

    // ------------------------------------------------------------------ GET / SET

    private static void Get(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!ctx.TryLookup<RedisString>(a[1].Span, false, out _, out var s)) return;
        if (s is null) ctx.Writer.WriteNull();
        else WriteValue(ctx.Writer, s);
    }

    private enum ExpireUnit { None, Ex, Px, ExAt, PxAt }

    /// <summary>Converts an EX/PX/EXAT/PXAT argument into absolute Unix ms; false (error written) if invalid.</summary>
    internal static bool TryAbsoluteExpiry(CommandContext ctx, string command, ReadOnlyMemory<byte> arg, int unitIndex, long now, out long at)
    {
        at = 0;
        if (!Args.TryLong(arg, out long n))
        {
            ctx.Writer.WriteRaw(Errors.NotInteger);
            return false;
        }

        bool ok = n > 0;
        if (ok)
        {
            try
            {
                at = unitIndex switch
                {
                    1 => checked(now + n * 1000),
                    2 => checked(now + n),
                    3 => checked(n * 1000),
                    _ => n,
                };
            }
            catch (OverflowException)
            {
                ok = false;
            }
        }

        if (!ok) ctx.Writer.WriteError(Errors.InvalidExpire(command));
        return ok;
    }

    private static int UnitOf(ReadOnlyMemory<byte> arg) =>
        Args.Is(arg, "EX"u8) ? 1 : Args.Is(arg, "PX"u8) ? 2 : Args.Is(arg, "EXAT"u8) ? 3 : Args.Is(arg, "PXAT"u8) ? 4 : 0;

    private static void Set(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        bool nx = false, xx = false, get = false, keepTtl = false;
        int unit = 0;
        long at = RedisEntry.NoExpiry;
        for (int i = 3; i < a.Length; i++)
        {
            int u;
            if (Args.Is(a[i], "NX"u8) && !xx) nx = true;
            else if (Args.Is(a[i], "XX"u8) && !nx) xx = true;
            else if (Args.Is(a[i], "GET"u8)) get = true;
            else if (Args.Is(a[i], "KEEPTTL"u8) && unit == 0) keepTtl = true;
            else if ((u = UnitOf(a[i])) != 0 && unit == 0 && !keepTtl && i + 1 < a.Length)
            {
                unit = u;
                if (!TryAbsoluteExpiry(ctx, "set", a[++i], u, ctx.Now, out at)) return;
            }
            else
            {
                ctx.Writer.WriteRaw(Errors.Syntax);
                return;
            }
        }

        var key = a[1].Span;
        var existing = ctx.LookupWrite(key);
        if (get && existing is not null && existing.Value is not RedisString)
        {
            ctx.Writer.WriteRaw(Errors.WrongType);
            return;
        }

        var old = existing?.Value as RedisString;
        if ((nx && existing is not null) || (xx && existing is null))
        {
            if (get && old is not null) WriteValue(ctx.Writer, old);
            else ctx.Writer.WriteNull();
            return;
        }

        if (get)
        {
            if (old is null) ctx.Writer.WriteNull();
            else WriteValue(ctx.Writer, old);
        }
        else
        {
            ctx.Writer.WriteOk();
        }

        if (unit != 0 && at <= ctx.Now)
        {
            // An absolute time in the past: the key would expire immediately, so just delete it.
            ctx.Db.Remove(key, ctx.Now);
            ctx.KeyModified(key);
            ctx.Propagate("DEL"u8.ToArray(), a[1]);
            return;
        }

        var entry = ctx.Db.Set(key, new RedisString(Args.Copy(a[2])), ctx.Now, keepTtl);
        if (unit != 0) ctx.Db.SetExpiry(entry, at);
        ctx.KeyModified(key);

        // Relative TTLs are propagated as absolute so AOF replay / replicas agree on the deadline.
        if (unit != 0) ctx.Propagate(SetName, a[1], a[2], PxAt, Ms(at));
        else if (keepTtl) ctx.Propagate(SetName, a[1], a[2], KeepTtl);
        else ctx.Propagate(SetName, a[1], a[2]);
    }

    private static void SetNx(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (ctx.LookupWrite(a[1].Span) is not null)
        {
            ctx.Writer.WriteInteger(0);
            return;
        }

        ctx.Db.Add(Args.Copy(a[1]), new RedisString(Args.Copy(a[2])));
        ctx.KeyModified(a[1].Span);
        ctx.Writer.WriteInteger(1);
    }

    private static void SetWithTtl(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a, int unitMs)
    {
        if (!TryAbsoluteExpiry(ctx, ctx.Command.Name, a[2], unitMs == 1000 ? 1 : 2, ctx.Now, out long at)) return;
        var entry = ctx.Db.Set(a[1].Span, new RedisString(Args.Copy(a[3])), ctx.Now);
        ctx.Db.SetExpiry(entry, at);
        ctx.KeyModified(a[1].Span);
        ctx.Propagate(SetName, a[1], a[3], PxAt, Ms(at));
        ctx.Writer.WriteOk();
    }

    private static void GetSet(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!ctx.TryLookup<RedisString>(a[1].Span, true, out _, out var old)) return;
        if (old is null) ctx.Writer.WriteNull();
        else WriteValue(ctx.Writer, old);
        ctx.Db.Set(a[1].Span, new RedisString(Args.Copy(a[2])), ctx.Now);
        ctx.KeyModified(a[1].Span);
        ctx.Propagate(SetName, a[1], a[2]);
    }

    private static void GetDel(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!ctx.TryLookup<RedisString>(a[1].Span, true, out _, out var old)) return;
        if (old is null)
        {
            ctx.Writer.WriteNull();
            return;
        }

        WriteValue(ctx.Writer, old);
        ctx.Db.Remove(a[1].Span, ctx.Now);
        ctx.KeyModified(a[1].Span);
        ctx.Propagate("DEL"u8.ToArray(), a[1]);
    }

    private static void GetEx(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        int unit = 0;
        bool persist = false;
        long at = 0;
        for (int i = 2; i < a.Length; i++)
        {
            int u;
            if (Args.Is(a[i], "PERSIST"u8) && unit == 0) persist = true;
            else if ((u = UnitOf(a[i])) != 0 && unit == 0 && !persist && i + 1 < a.Length)
            {
                unit = u;
                if (!TryAbsoluteExpiry(ctx, "getex", a[++i], u, ctx.Now, out at)) return;
            }
            else
            {
                ctx.Writer.WriteRaw(Errors.Syntax);
                return;
            }
        }

        if (!ctx.TryLookup<RedisString>(a[1].Span, true, out var entry, out var s)) return;
        if (s is null)
        {
            ctx.Writer.WriteNull();
            return;
        }

        WriteValue(ctx.Writer, s);
        if (unit != 0)
        {
            if (at <= ctx.Now)
            {
                ctx.Db.Remove(a[1].Span, ctx.Now);
                ctx.Propagate("DEL"u8.ToArray(), a[1]);
            }
            else
            {
                ctx.Db.SetExpiry(entry!, at);
                ctx.Propagate("PEXPIREAT"u8.ToArray(), a[1], Ms(at));
            }

            ctx.KeyModified(a[1].Span);
        }
        else if (persist && entry!.HasExpiry)
        {
            ctx.Db.ClearExpiry(entry);
            ctx.KeyModified(a[1].Span);
            ctx.Propagate("PERSIST"u8.ToArray(), a[1]);
        }
    }

    // ------------------------------------------------------------------ multi-key

    private static void MGet(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        var w = ctx.Writer;
        w.WriteArrayHeader(a.Length - 1);
        for (int i = 1; i < a.Length; i++)
        {
            // MGET never fails with WRONGTYPE: non-strings read as nil.
            if (ctx.LookupRead(a[i].Span)?.Value is RedisString s) WriteValue(w, s);
            else w.WriteNull();
        }
    }

    private static void MSet(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if ((a.Length - 1) % 2 != 0)
        {
            ctx.Writer.WriteError(Errors.WrongArgs(ctx.Command.Name));
            return;
        }

        for (int i = 1; i < a.Length; i += 2)
        {
            ctx.Db.Set(a[i].Span, new RedisString(Args.Copy(a[i + 1])), ctx.Now);
            ctx.KeyModified(a[i].Span);
        }

        ctx.Writer.WriteOk();
    }

    private static void MSetNx(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if ((a.Length - 1) % 2 != 0)
        {
            ctx.Writer.WriteError(Errors.WrongArgs(ctx.Command.Name));
            return;
        }

        for (int i = 1; i < a.Length; i += 2)
        {
            if (ctx.LookupWrite(a[i].Span) is not null)
            {
                ctx.Writer.WriteInteger(0);
                return;
            }
        }

        for (int i = 1; i < a.Length; i += 2)
        {
            ctx.Db.Set(a[i].Span, new RedisString(Args.Copy(a[i + 1])), ctx.Now);
            ctx.KeyModified(a[i].Span);
        }

        ctx.Writer.WriteInteger(1);
    }

    // ------------------------------------------------------------------ counters

    private static void DecrBy(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!Args.ReadLong(ctx, a[2], out long d)) return;
        if (d == long.MinValue)
        {
            ctx.Writer.WriteError("ERR decrement would overflow");
            return;
        }

        IncrBy(ctx, a[1], -d);
    }

    /// <summary>
    /// INCR/DECR/INCRBY/DECRBY. The int encoding means a hot counter is mutated in place: no parse, no
    /// format, no allocation per increment. TTL is preserved, as in Redis.
    /// </summary>
    private static void IncrBy(CommandContext ctx, ReadOnlyMemory<byte> key, long delta)
    {
        if (!ctx.TryLookup<RedisString>(key.Span, true, out _, out var s)) return;
        long value;
        if (s is null)
        {
            value = delta;
            ctx.Db.Add(Args.Copy(key), new RedisString(value));
        }
        else
        {
            if (!s.TryGetInteger(out long current))
            {
                ctx.Writer.WriteRaw(Errors.NotInteger);
                return;
            }

            if ((delta > 0 && current > long.MaxValue - delta) || (delta < 0 && current < long.MinValue - delta))
            {
                ctx.Writer.WriteRaw(Errors.Overflow);
                return;
            }

            value = current + delta;
            s.SetInteger(value);
        }

        ctx.KeyModified(key.Span);
        ctx.Writer.WriteInteger(value);
    }

    private static void IncrByFloat(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!Args.TryDouble(a[2], out double incr))
        {
            ctx.Writer.WriteRaw(Errors.NotFloat);
            return;
        }

        if (!ctx.TryLookup<RedisString>(a[1].Span, true, out var entry, out var s)) return;
        double current = 0;
        if (s is not null)
        {
            Span<byte> scratch = stackalloc byte[20];
            if (!RespReader.TryParseDouble(s.AsSpan(scratch), out current))
            {
                ctx.Writer.WriteRaw(Errors.NotFloat);
                return;
            }
        }

        double result = current + incr;
        if (double.IsNaN(result) || double.IsInfinity(result))
        {
            ctx.Writer.WriteRaw(Errors.NaNOrInfinity);
            return;
        }

        Span<byte> buf = stackalloc byte[32];
        int n = RespWriter.FormatDouble(result, buf);
        var bytes = buf[..n].ToArray();
        if (s is null) ctx.Db.Add(Args.Copy(a[1]), new RedisString(bytes));
        else s.SetBytes(bytes, modifiedInPlace: false);
        ctx.KeyModified(a[1].Span);
        ctx.Writer.WriteBulkString(bytes);
        // Propagate the result, not the increment: float addition is not guaranteed bit-identical on replay.
        ctx.Propagate(SetName, a[1], bytes, KeepTtl);
    }

    // ------------------------------------------------------------------ ranges

    private static void Append(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!ctx.TryLookup<RedisString>(a[1].Span, true, out _, out var s)) return;
        int length;
        if (s is null)
        {
            var bytes = Args.Copy(a[2]);
            ctx.Db.Add(Args.Copy(a[1]), new RedisString(bytes));
            length = bytes.Length;
        }
        else
        {
            var cur = s.GetBytes();
            if ((long)cur.Length + a[2].Length > RespLimits.MaxBulkLength)
            {
                ctx.Writer.WriteRaw(Errors.StringTooLong);
                return;
            }

            var next = new byte[cur.Length + a[2].Length];
            cur.CopyTo(next, 0);
            a[2].Span.CopyTo(next.AsSpan(cur.Length));
            s.SetBytes(next);
            length = next.Length;
        }

        ctx.KeyModified(a[1].Span);
        ctx.Writer.WriteInteger(length);
    }

    private static void StrLen(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!ctx.TryLookup<RedisString>(a[1].Span, false, out _, out var s)) return;
        ctx.Writer.WriteInteger(s?.Length ?? 0);
    }

    private static void GetRange(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!Args.ReadLong(ctx, a[2], out long start) || !Args.ReadLong(ctx, a[3], out long end)) return;
        if (!ctx.TryLookup<RedisString>(a[1].Span, false, out _, out var s)) return;
        if (s is null)
        {
            ctx.Writer.WriteBulkString(ReadOnlySpan<byte>.Empty);
            return;
        }

        Span<byte> scratch = stackalloc byte[20];
        var v = s.AsSpan(scratch);
        long len = v.Length;
        if (start < 0 && end < 0 && start > end)
        {
            ctx.Writer.WriteBulkString(ReadOnlySpan<byte>.Empty);
            return;
        }

        if (start < 0) start = Math.Max(0, len + start);
        if (end < 0) end = Math.Max(0, len + end);
        if (end >= len) end = len - 1;
        if (len == 0 || start > end)
        {
            ctx.Writer.WriteBulkString(ReadOnlySpan<byte>.Empty);
            return;
        }

        ctx.Writer.WriteBulkString(v[(int)start..(int)(end + 1)]);
    }

    private static void SetRange(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!Args.ReadLong(ctx, a[2], out long offset)) return;
        if (offset < 0)
        {
            ctx.Writer.WriteRaw(Errors.OffsetOutOfRange);
            return;
        }

        if (!ctx.TryLookup<RedisString>(a[1].Span, true, out _, out var s)) return;
        var value = a[3].Span;
        if (value.Length == 0)
        {
            ctx.Writer.WriteInteger(s?.Length ?? 0);
            return;
        }

        if (offset + value.Length > RespLimits.MaxBulkLength)
        {
            ctx.Writer.WriteRaw(Errors.StringTooLong);
            return;
        }

        var cur = s?.GetBytes() ?? [];
        int newLen = (int)Math.Max(cur.Length, offset + value.Length);
        var next = new byte[newLen];
        cur.CopyTo(next, 0);
        value.CopyTo(next.AsSpan((int)offset));
        if (s is null) ctx.Db.Add(Args.Copy(a[1]), new RedisString(next));
        else s.SetBytes(next);
        ctx.KeyModified(a[1].Span);
        ctx.Writer.WriteInteger(newLen);
    }
}
