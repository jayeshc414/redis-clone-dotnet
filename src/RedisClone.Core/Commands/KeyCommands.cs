using System.Globalization;
using System.Text;
using RedisClone.Storage;
using static RedisClone.Commands.CommandFlags;

namespace RedisClone.Commands;

/// <summary>Generic keyspace commands: DEL, EXISTS, EXPIRE family, TTL, TYPE, KEYS, SCAN, RENAME...</summary>
public static class KeyCommands
{
    public static void Register(CommandTable t)
    {
        t.Add("del", -2, Write, 1, -1, 1, Del);
        t.Add("unlink", -2, Write | Fast, 1, -1, 1, Del);
        t.Add("exists", -2, ReadOnly | Fast, 1, -1, 1, Exists);
        t.Add("touch", -2, ReadOnly | Fast, 1, -1, 1, Exists);
        t.Add("expire", -3, Write | Fast, 1, 1, 1, (c, a) => Expire(c, a, 1000, false));
        t.Add("pexpire", -3, Write | Fast, 1, 1, 1, (c, a) => Expire(c, a, 1, false));
        t.Add("expireat", -3, Write | Fast, 1, 1, 1, (c, a) => Expire(c, a, 1000, true));
        t.Add("pexpireat", -3, Write | Fast, 1, 1, 1, (c, a) => Expire(c, a, 1, true));
        t.Add("ttl", 2, ReadOnly | Fast, 1, 1, 1, (c, a) => Ttl(c, a, ms: false, absolute: false));
        t.Add("pttl", 2, ReadOnly | Fast, 1, 1, 1, (c, a) => Ttl(c, a, ms: true, absolute: false));
        t.Add("expiretime", 2, ReadOnly | Fast, 1, 1, 1, (c, a) => Ttl(c, a, ms: false, absolute: true));
        t.Add("pexpiretime", 2, ReadOnly | Fast, 1, 1, 1, (c, a) => Ttl(c, a, ms: true, absolute: true));
        t.Add("persist", 2, Write | Fast, 1, 1, 1, Persist);
        t.Add("type", 2, ReadOnly | Fast, 1, 1, 1, Type);
        t.Add("keys", 2, ReadOnly | Global, 0, 0, 0, Keys);
        t.Add("scan", -2, ReadOnly | Global, 0, 0, 0, Scan);
        t.Add("randomkey", 1, ReadOnly | Global, 0, 0, 0, RandomKey);
        t.Add("rename", 3, Write, 1, 2, 1, (c, a) => Rename(c, a, nx: false));
        t.Add("renamenx", 3, Write | Fast, 1, 2, 1, (c, a) => Rename(c, a, nx: true));
        t.Add("object", -2, ReadOnly, 2, 2, 1, ObjectCmd);
    }

    private static void Del(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        int removed = 0;
        for (int i = 1; i < a.Length; i++)
        {
            if (ctx.Db.Remove(a[i].Span, ctx.Now))
            {
                removed++;
                ctx.KeyModified(a[i].Span);
            }
        }

        ctx.Writer.WriteInteger(removed);
    }

    private static void Exists(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        int count = 0;
        for (int i = 1; i < a.Length; i++)
        {
            if (ctx.LookupRead(a[i].Span) is not null) count++;
        }

        ctx.Writer.WriteInteger(count);
    }

    private static void Expire(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a, long unitMs, bool absolute)
    {
        var w = ctx.Writer;
        if (!Args.ReadLong(ctx, a[2], out long when)) return;
        bool nx = false, xx = false, gt = false, lt = false;
        for (int i = 3; i < a.Length; i++)
        {
            if (Args.Is(a[i], "NX"u8)) nx = true;
            else if (Args.Is(a[i], "XX"u8)) xx = true;
            else if (Args.Is(a[i], "GT"u8)) gt = true;
            else if (Args.Is(a[i], "LT"u8)) lt = true;
            else
            {
                w.WriteError($"ERR Unsupported option {Args.Text(a[i])}");
                return;
            }
        }

        if (nx && (xx || gt || lt))
        {
            w.WriteError("ERR NX and XX, GT or LT options at the same time are not compatible");
            return;
        }

        if (gt && lt)
        {
            w.WriteError("ERR GT and LT options at the same time are not compatible");
            return;
        }

        long at;
        try
        {
            at = checked(when * unitMs);
            if (!absolute) at = checked(at + ctx.Now);
        }
        catch (OverflowException)
        {
            w.WriteError(Errors.InvalidExpire(ctx.Command.Name));
            return;
        }

        var e = ctx.LookupWrite(a[1].Span);
        if (e is null)
        {
            w.WriteInteger(0);
            return;
        }

        // A key without TTL has an "infinite" TTL for GT/LT purposes.
        if ((nx && e.HasExpiry) || (xx && !e.HasExpiry) || (gt && (!e.HasExpiry || at <= e.ExpiresAt)) || (lt && e.HasExpiry && at >= e.ExpiresAt))
        {
            w.WriteInteger(0);
            return;
        }

        if (at <= ctx.Now)
        {
            ctx.Db.Remove(a[1].Span, ctx.Now);
            ctx.Propagate("DEL"u8.ToArray(), a[1]);
        }
        else
        {
            ctx.Db.SetExpiry(e, at);
            ctx.Propagate("PEXPIREAT"u8.ToArray(), a[1], StringCommands.Ms(at));
        }

        ctx.KeyModified(a[1].Span);
        w.WriteInteger(1);
    }

    private static void Ttl(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a, bool ms, bool absolute)
    {
        var e = ctx.LookupRead(a[1].Span);
        if (e is null)
        {
            ctx.Writer.WriteInteger(-2);
            return;
        }

        if (!e.HasExpiry)
        {
            ctx.Writer.WriteInteger(-1);
            return;
        }

        if (absolute)
        {
            ctx.Writer.WriteInteger(ms ? e.ExpiresAt : e.ExpiresAt / 1000);
            return;
        }

        long remaining = Math.Max(0, e.ExpiresAt - ctx.Now);
        ctx.Writer.WriteInteger(ms ? remaining : (remaining + 500) / 1000);
    }

    private static void Persist(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        var e = ctx.LookupWrite(a[1].Span);
        if (e is null || !e.HasExpiry)
        {
            ctx.Writer.WriteInteger(0);
            return;
        }

        ctx.Db.ClearExpiry(e);
        ctx.KeyModified(a[1].Span);
        ctx.Writer.WriteInteger(1);
    }

    private static void Type(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        var e = ctx.LookupRead(a[1].Span);
        ctx.Writer.WriteSimpleString(e is null ? "none" : RedisObject.TypeName(e.Value.Type));
    }

    private static void Keys(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        var pattern = a[1].Span;
        bool all = pattern.Length == 1 && pattern[0] == (byte)'*';
        var result = new List<byte[]>();
        foreach (var shard in ctx.Server.Executor.Shards)
        {
            foreach (var e in shard.Databases[ctx.Client.DbIndex].LiveEntries(ctx.Now))
            {
                if (all || GlobMatcher.IsMatch(pattern, e.Key)) result.Add(e.Key);
            }
        }

        ctx.Writer.WriteArrayHeader(result.Count);
        foreach (var k in result) ctx.Writer.WriteBulkString(k);
    }

    private static void Scan(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        var w = ctx.Writer;
        if (!ulong.TryParse(a[1].Span, NumberStyles.None, CultureInfo.InvariantCulture, out ulong cursor))
        {
            w.WriteRaw(Errors.InvalidCursor);
            return;
        }

        if (!TryParseScanOptions(ctx, a, 2, allowType: true, out var match, out long count, out var type)) return;

        // With N shards the cursor is inner * N + shard: scan shard by shard, each with its own
        // reverse-binary cursor, so the SCAN guarantees hold per shard and therefore overall.
        var shards = ctx.Server.Executor.Shards;
        ulong n = (ulong)shards.Count;
        int shardIndex = (int)(cursor % n);
        ulong inner = cursor / n;
        var found = new List<RedisEntry>();
        long maxIterations = count * 10;
        do
        {
            inner = shards[shardIndex].Databases[ctx.Client.DbIndex].Keys.Scan(inner, found.Add);
            if (inner == 0)
            {
                if (++shardIndex == shards.Count) break;
            }
        }
        while (--maxIterations > 0 && found.Count < count);

        cursor = shardIndex == shards.Count ? 0 : (inner * n) + (ulong)shardIndex;

        var keep = new List<byte[]>(found.Count);
        foreach (var e in found)
        {
            if (e.IsExpired(ctx.Now)) continue; // reaped lazily by the next lookup
            if (match is not null && !GlobMatcher.IsMatch(match, e.Key)) continue;
            if (type is not null && RedisObject.TypeName(e.Value.Type) != type) continue;
            keep.Add(e.Key);
        }

        w.WriteArrayHeader(2);
        w.WriteBulkString(Encoding.ASCII.GetBytes(cursor.ToString(CultureInfo.InvariantCulture)));
        w.WriteArrayHeader(keep.Count);
        foreach (var k in keep) w.WriteBulkString(k);
    }

    /// <summary>Parses [MATCH pattern] [COUNT n] [TYPE t] shared by SCAN/HSCAN/SSCAN/ZSCAN.</summary>
    internal static bool TryParseScanOptions(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a, int start, bool allowType,
        out byte[]? match, out long count, out string? type)
    {
        match = null;
        count = 10;
        type = null;
        for (int i = start; i < a.Length; i++)
        {
            if (Args.Is(a[i], "MATCH"u8) && i + 1 < a.Length)
            {
                match = Args.Copy(a[++i]);
                if (match is [(byte)'*']) match = null;
            }
            else if (Args.Is(a[i], "COUNT"u8) && i + 1 < a.Length)
            {
                if (!Args.ReadLong(ctx, a[++i], out count)) return false;
                if (count < 1)
                {
                    ctx.Writer.WriteRaw(Errors.Syntax);
                    return false;
                }
            }
            else if (allowType && Args.Is(a[i], "TYPE"u8) && i + 1 < a.Length)
            {
                type = Args.Text(a[++i]).ToLowerInvariant();
            }
            else
            {
                ctx.Writer.WriteRaw(Errors.Syntax);
                return false;
            }
        }

        return true;
    }

    private static void RandomKey(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        // Pick a shard weighted by its key count, then a random key in it.
        var shards = ctx.Server.Executor.Shards;
        long total = shards.Sum(s => (long)s.Databases[ctx.Client.DbIndex].Count);
        RedisEntry? e = null;
        if (total > 0)
        {
            long pick = ctx.Shard.Random.NextInt64(total);
            foreach (var s in shards)
            {
                var db = s.Databases[ctx.Client.DbIndex];
                if (pick < db.Count)
                {
                    e = db.GetRandom(ctx.Now, ctx.Shard.Random);
                    break;
                }

                pick -= db.Count;
            }
        }

        if (e is null) ctx.Writer.WriteNull();
        else ctx.Writer.WriteBulkString(e.Key);
    }

    private static void Rename(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a, bool nx)
    {
        var src = ctx.LookupWrite(a[1].Span);
        if (src is null)
        {
            ctx.Writer.WriteRaw(Errors.NoSuchKey);
            return;
        }

        if (a[1].Span.SequenceEqual(a[2].Span))
        {
            if (nx) ctx.Writer.WriteInteger(0);
            else ctx.Writer.WriteOk();
            return;
        }

        if (ctx.LookupWrite(a[2].Span) is not null)
        {
            if (nx)
            {
                ctx.Writer.WriteInteger(0);
                return;
            }

            ctx.Db.Remove(a[2].Span, ctx.Now);
        }

        long expiresAt = src.ExpiresAt;
        ctx.Db.Remove(a[1].Span, ctx.Now);
        var moved = ctx.Db.Add(Args.Copy(a[2]), src.Value);
        if (expiresAt != RedisEntry.NoExpiry) ctx.Db.SetExpiry(moved, expiresAt);
        ctx.KeyModified(a[1].Span);
        ctx.KeyModified(a[2].Span);
        if (nx) ctx.Writer.WriteInteger(1);
        else ctx.Writer.WriteOk();
    }

    private static void ObjectCmd(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        var w = ctx.Writer;
        if (Args.Is(a[1], "HELP"u8))
        {
            w.WriteArrayHeader(2);
            w.WriteSimpleString("OBJECT ENCODING <key>");
            w.WriteSimpleString("OBJECT REFCOUNT <key>");
            return;
        }

        if (a.Length != 3)
        {
            w.WriteError($"ERR unknown subcommand or wrong number of arguments for '{Args.Text(a[1])}'. Try OBJECT HELP.");
            return;
        }

        var e = ctx.LookupRead(a[2].Span);
        if (e is null)
        {
            w.WriteNull();
            return;
        }

        if (Args.Is(a[1], "ENCODING"u8)) w.WriteBulkString(e.Value.Encoding);
        else if (Args.Is(a[1], "REFCOUNT"u8)) w.WriteInteger(1);
        else if (Args.Is(a[1], "IDLETIME"u8) || Args.Is(a[1], "FREQ"u8)) w.WriteInteger(0);
        else w.WriteError($"ERR unknown subcommand '{Args.Text(a[1])}'. Try OBJECT HELP.");
    }
}
