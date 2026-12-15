using System.Globalization;
using System.Text;
using RedisClone.Protocol;
using RedisClone.Server;
using RedisClone.Storage;
using static RedisClone.Commands.CommandFlags;

namespace RedisClone.Commands;

/// <summary>
/// Streams: XADD, XLEN, XRANGE, XREVRANGE, XREAD, XDEL, XTRIM, XSETID, consumer groups (XGROUP,
/// XREADGROUP, XACK, XPENDING, XCLAIM, XAUTOCLAIM) and XINFO, with Redis 7 semantics.
/// <para>
/// Everything that depends on the clock or on the order of events is propagated as an explicit,
/// deterministic command, as Redis does: XADD with "*" carries the generated ID, approximate trims
/// become exact ones, and what XREADGROUP/XCLAIM/XAUTOCLAIM did to a group is replayed as
/// "XCLAIM ... TIME t RETRYCOUNT n FORCE JUSTID LASTID id" and "XGROUP SETID ... ENTRIESREAD n".
/// </para>
/// </summary>
public static class StreamCommands
{
    private static readonly byte[] XAddName = "XADD"u8.ToArray(), XTrimName = "XTRIM"u8.ToArray(), XClaimName = "XCLAIM"u8.ToArray();
    private static readonly byte[] XGroupName = "XGROUP"u8.ToArray(), SetIdName = "SETID"u8.ToArray(), CreateConsumerName = "CREATECONSUMER"u8.ToArray();
    private static readonly byte[] MaxLenName = "MAXLEN"u8.ToArray(), EqName = "="u8.ToArray(), NoMkStreamName = "NOMKSTREAM"u8.ToArray();
    private static readonly byte[] ZeroArg = "0"u8.ToArray(), TimeName = "TIME"u8.ToArray(), RetryCountName = "RETRYCOUNT"u8.ToArray();
    private static readonly byte[] ForceName = "FORCE"u8.ToArray(), JustIdName = "JUSTID"u8.ToArray(), LastIdName = "LASTID"u8.ToArray();
    private static readonly byte[] EntriesReadName = "ENTRIESREAD"u8.ToArray();

    private const string InvalidId = "ERR Invalid stream ID specified as stream command argument";

    public static void Register(CommandTable t)
    {
        t.Add("xadd", -5, Write | Fast, 1, 1, 1, XAdd);
        t.Add("xlen", 2, ReadOnly | Fast, 1, 1, 1, XLen);
        t.Add("xrange", -4, ReadOnly, 1, 1, 1, (c, a) => XRange(c, a, reverse: false));
        t.Add("xrevrange", -4, ReadOnly, 1, 1, 1, (c, a) => XRange(c, a, reverse: true));
        t.Add("xdel", -3, Write | Fast, 1, 1, 1, XDel);
        t.Add("xtrim", -4, Write, 1, 1, 1, XTrim);
        t.Add("xsetid", -3, Write | Fast, 1, 1, 1, XSetId);
        t.Add("xread", -4, ReadOnly, 0, 0, 0, (c, a) => XRead(c, a, group: false));
        t.Add("xreadgroup", -7, Write, 0, 0, 0, (c, a) => XRead(c, a, group: true));
        t.Add("xgroup", -2, Write, 2, 2, 1, XGroup);
        t.Add("xack", -4, Write | Fast, 1, 1, 1, XAck);
        t.Add("xpending", -3, ReadOnly, 1, 1, 1, XPending);
        t.Add("xclaim", -6, Write | Fast, 1, 1, 1, XClaim);
        t.Add("xautoclaim", -6, Write | Fast, 1, 1, 1, XAutoClaim);
        t.Add("xinfo", -2, ReadOnly, 2, 2, 1, XInfo);
        t.Find("xread"u8)!.KeyFinder = StreamsKeys;
        t.Find("xreadgroup"u8)!.KeyFinder = StreamsKeys;
    }

    /// <summary>XREAD/XREADGROUP keys: the first half of the arguments after STREAMS.</summary>
    private static int StreamsKeys(ReadOnlySpan<ReadOnlyMemory<byte>> args, Span<int> dest)
    {
        for (int i = 1; i < args.Length; i++)
        {
            if (!Args.Is(args[i], "STREAMS"u8)) continue;
            int rest = args.Length - i - 1;
            if (rest == 0 || rest % 2 != 0) return 0;
            int n = 0;
            for (int k = 0; k < rest / 2 && n < dest.Length; k++) dest[n++] = i + 1 + k;
            return n;
        }

        return 0;
    }

    // ------------------------------------------------------------------ helpers

    private static ReadOnlyMemory<byte> IdArg(StreamId id) => id.ToBytes();

    private static ReadOnlyMemory<byte> NumArg(long n) => Encoding.ASCII.GetBytes(n.ToString(CultureInfo.InvariantCulture));

    public static void WriteId(RespWriter w, StreamId id)
    {
        Span<byte> buf = stackalloc byte[48];
        w.WriteBulkString(buf[..id.Format(buf)]);
    }

    public static void WriteEntry(RespWriter w, StreamEntry e)
    {
        w.WriteArrayHeader(2);
        WriteId(w, e.Id);
        w.WriteArrayHeader(e.Fields.Length);
        foreach (var f in e.Fields) w.WriteBulkString(f);
    }

    /// <summary>Strict ID ("ms-seq" or "ms", no "-"/"+"); writes the error on failure.</summary>
    private static bool ParseStrict(CommandContext ctx, ReadOnlyMemory<byte> arg, ulong missingSeq, out StreamId id)
    {
        if (StreamId.TryParse(arg.Span, missingSeq, out id, allowAutoSeq: false, out _)) return true;
        ctx.Writer.WriteError(InvalidId);
        return false;
    }

    /// <summary>A range bound: "-", "+", an ID, or "(ID" (exclusive).</summary>
    private static bool ParseBound(CommandContext ctx, ReadOnlyMemory<byte> arg, ulong missingSeq, bool isStart, out StreamId id)
    {
        var s = arg.Span;
        if (s.Length > 1 && s[0] == '(')
        {
            if (!StreamId.TryParse(s[1..], missingSeq, out id, allowAutoSeq: false, out _))
            {
                ctx.Writer.WriteError(InvalidId);
                return false;
            }

            bool ok = isStart ? id.TryIncrement(out id) : id.TryDecrement(out id);
            if (!ok) ctx.Writer.WriteError(isStart ? "ERR invalid start ID for the interval" : "ERR invalid end ID for the interval");
            return ok;
        }

        if (s.Length == 1 && s[0] == '-')
        {
            id = StreamId.Zero;
            return true;
        }

        if (s.Length == 1 && s[0] == '+')
        {
            id = StreamId.Max;
            return true;
        }

        return ParseStrict(ctx, arg, missingSeq, out id);
    }

    private static bool Lookup(CommandContext ctx, ReadOnlySpan<byte> key, bool forWrite, out RedisStream? s) =>
        ctx.TryLookup(key, forWrite, out _, out s);

    private static void NoGroup(CommandContext ctx, ReadOnlyMemory<byte> key, ReadOnlyMemory<byte> group, string suffix = "") =>
        ctx.Writer.WriteError($"NOGROUP No such key '{Args.Text(key)}' or consumer group '{Args.Text(group)}'{suffix}");

    private static void NoSuchGroupForKey(CommandContext ctx, ReadOnlyMemory<byte> key, ReadOnlyMemory<byte> group) =>
        ctx.Writer.WriteError($"NOGROUP No such consumer group '{Args.Text(group)}' for key name '{Args.Text(key)}'");

    private static StreamConsumer GetOrCreateConsumer(CommandContext ctx, ConsumerGroup g, ReadOnlyMemory<byte> key, ReadOnlyMemory<byte> name, out bool created)
    {
        if (g.FindConsumer(name.Span) is { } c)
        {
            created = false;
            return c;
        }

        var bytes = name.ToArray();
        c = new StreamConsumer(bytes, ctx.Now);
        g.AddConsumer(c);
        created = true;
        ctx.Dirty++;
        ctx.Propagate(XGroupName, CreateConsumerName, key, g.Name, bytes);
        return c;
    }

    /// <summary>What an XCLAIM-family change or a group delivery looks like on a replica or in the AOF.</summary>
    private static void PropagateClaim(CommandContext ctx, ReadOnlyMemory<byte> key, ConsumerGroup g, StreamId id, PendingEntry p) =>
        ctx.Propagate(XClaimName, key, g.Name, p.Owner!.Name, ZeroArg, IdArg(id), TimeName, NumArg(p.DeliveryTime),
            RetryCountName, NumArg(p.DeliveryCount), ForceName, JustIdName, LastIdName, IdArg(g.LastDelivered));

    private static void PropagateGroupId(CommandContext ctx, ReadOnlyMemory<byte> key, ConsumerGroup g) =>
        ctx.Propagate(XGroupName, SetIdName, key, g.Name, IdArg(g.LastDelivered), EntriesReadName, NumArg(g.EntriesRead));

    // ------------------------------------------------------------------ trimming

    private enum TrimStrategy { None, MaxLen, MinId }

    private struct TrimArgs
    {
        public TrimStrategy Strategy;
        public bool Approx;
        public long MaxLen;
        public StreamId MinId;
        public long Limit;
        public bool LimitGiven;
        public bool NoMkStream;
        public bool IdGiven;
        public bool SeqGiven;
        public StreamId Id;
        public int IdIndex;
    }

    /// <summary>Redis' streamParseAddOrTrimArgsOrReply, for XADD (<paramref name="xadd"/>) and XTRIM.</summary>
    private static bool ParseTrim(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a, bool xadd, out TrimArgs t)
    {
        t = default;
        t.SeqGiven = true;
        int i = 2;
        for (; i < a.Length; i++)
        {
            int more = a.Length - 1 - i;
            var opt = a[i];
            if (xadd && opt.Length == 1 && opt.Span[0] == '*')
            {
                break;
            }
            else if (Args.Is(opt, "MAXLEN"u8) && more > 0)
            {
                if (more >= 2 && IsApproxMarker(a[i + 1], out bool approx))
                {
                    t.Approx = approx;
                    i++;
                }

                if (!Args.TryLong(a[i + 1], out t.MaxLen))
                {
                    ctx.Writer.WriteRaw(Errors.NotInteger);
                    return false;
                }

                if (t.MaxLen < 0)
                {
                    ctx.Writer.WriteError("ERR The MAXLEN argument must be >= 0.");
                    return false;
                }

                i++;
                t.Strategy = TrimStrategy.MaxLen;
            }
            else if (Args.Is(opt, "MINID"u8) && more > 0)
            {
                if (more >= 2 && IsApproxMarker(a[i + 1], out bool approx))
                {
                    t.Approx = approx;
                    i++;
                }

                if (!ParseStrict(ctx, a[i + 1], 0, out t.MinId)) return false;
                i++;
                t.Strategy = TrimStrategy.MinId;
            }
            else if (Args.Is(opt, "LIMIT"u8) && more > 0)
            {
                if (!Args.TryLong(a[i + 1], out t.Limit))
                {
                    ctx.Writer.WriteRaw(Errors.NotInteger);
                    return false;
                }

                if (t.Limit < 0)
                {
                    ctx.Writer.WriteError("ERR The LIMIT argument must be >= 0.");
                    return false;
                }

                t.LimitGiven = true;
                i++;
            }
            else if (xadd && Args.Is(opt, "NOMKSTREAM"u8))
            {
                t.NoMkStream = true;
            }
            else if (xadd)
            {
                if (!StreamId.TryParse(opt.Span, 0, out t.Id, allowAutoSeq: true, out t.SeqGiven))
                {
                    ctx.Writer.WriteError(InvalidId);
                    return false;
                }

                t.IdGiven = true;
                break;
            }
            else
            {
                ctx.Writer.WriteRaw(Errors.Syntax);
                return false;
            }
        }

        t.IdIndex = i;
        if (t.LimitGiven && t.Strategy == TrimStrategy.None)
        {
            ctx.Writer.WriteError("ERR syntax error, LIMIT cannot be used without specifying a trimming strategy");
            return false;
        }

        if (!xadd && t.Strategy == TrimStrategy.None)
        {
            ctx.Writer.WriteError("ERR syntax error, XTRIM must be called with a trimming strategy");
            return false;
        }

        if (t.LimitGiven)
        {
            if (!t.Approx)
            {
                ctx.Writer.WriteError("ERR syntax error, LIMIT cannot be used without the special ~ option");
                return false;
            }
        }
        else
        {
            // Redis' default: 100 × stream-node-max-entries for "~", no limit for exact trims.
            t.Limit = t.Approx ? 100 * StreamLog.ChunkSize : 0;
        }

        return true;
    }

    private static bool IsApproxMarker(ReadOnlyMemory<byte> arg, out bool approx)
    {
        approx = arg.Length == 1 && arg.Span[0] == '~';
        return arg.Length == 1 && (arg.Span[0] == '~' || arg.Span[0] == '=');
    }

    private static long Trim(RedisStream s, in TrimArgs t)
    {
        var log = s.Log;
        long maxLen = t.MaxLen;
        var minId = t.MinId;
        return t.Strategy switch
        {
            TrimStrategy.MaxLen => log.TrimFront((_, n) => log.Count - n >= maxLen, t.Approx, t.Limit),
            TrimStrategy.MinId => log.TrimFront((e, _) => e.Id < minId, t.Approx, t.Limit),
            _ => 0,
        };
    }

    // ------------------------------------------------------------------ XADD / XLEN / XRANGE / XDEL / XTRIM / XSETID

    private static void XAdd(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!ParseTrim(ctx, a, xadd: true, out var t)) return;
        int fieldPos = t.IdIndex + 1;
        int nf = a.Length - fieldPos;
        if (nf < 2 || nf % 2 != 0)
        {
            ctx.Writer.WriteError(Errors.WrongArgs("xadd"));
            return;
        }

        if (t.IdGiven && t.SeqGiven && t.Id.IsZero)
        {
            ctx.Writer.WriteError("ERR The ID specified in XADD must be greater than 0-0");
            return;
        }

        var key = a[1].Span;
        if (!Lookup(ctx, key, forWrite: true, out var s)) return;
        bool created = false;
        if (s is null)
        {
            if (t.NoMkStream)
            {
                ctx.Writer.WriteNull();
                return;
            }

            s = new RedisStream();
            created = true;
        }

        if (s.LastId == StreamId.Max)
        {
            ctx.Writer.WriteError("ERR The stream has exhausted the last possible ID, unable to add more items");
            return;
        }

        StreamId id;
        bool ok = true;
        if (!t.IdGiven)
        {
            ulong now = (ulong)Math.Max(0, ctx.Now);
            if (now > s.LastId.Ms) id = new StreamId(now, 0);
            else ok = s.LastId.TryIncrement(out id);
        }
        else if (!t.SeqGiven)
        {
            if (s.LastId.Ms == t.Id.Ms)
            {
                ok = s.LastId.Seq != ulong.MaxValue;
                id = new StreamId(t.Id.Ms, s.LastId.Seq + (ok ? 1UL : 0));
            }
            else
            {
                id = t.Id;
            }
        }
        else
        {
            id = t.Id;
        }

        if (!ok || id <= s.LastId)
        {
            ctx.Writer.WriteError("ERR The ID specified in XADD is equal or smaller than the target stream top item");
            return;
        }

        if (created) ctx.Db.Add(key.ToArray(), s);
        // Entries usually repeat the previous entry's field names: share those arrays instead of copying them
        // again (Redis' listpack nodes store a "master entry" for the same reason).
        var prev = s.Log.Last?.Fields;
        var fields = new byte[nf][];
        for (int i = 0; i < nf; i++)
        {
            var arg = a[fieldPos + i].Span;
            fields[i] = i % 2 == 0 && prev is not null && i < prev.Length && arg.SequenceEqual(prev[i]) ? prev[i] : arg.ToArray();
        }
        s.Log.Append(new StreamEntry(id, fields));
        s.LastId = id;
        s.EntriesAdded++;
        long trimmed = Trim(s, t);

        // Replicas and the AOF get the ID that was generated, and an exact trim to the resulting length.
        var idBytes = id.ToBytes();
        var prop = new List<ReadOnlyMemory<byte>>(4 + nf) { XAddName, a[1] };
        if (t.NoMkStream) prop.Add(NoMkStreamName);
        prop.Add(idBytes);
        for (int i = 0; i < nf; i++) prop.Add(a[fieldPos + i]);
        ctx.Propagate([.. prop]);
        if (trimmed > 0) ctx.Propagate(XTrimName, a[1], MaxLenName, EqName, NumArg(s.Length));
        ctx.KeyModified(key);
        ctx.Writer.WriteBulkString(idBytes);
    }

    private static void XLen(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!Lookup(ctx, a[1].Span, forWrite: false, out var s)) return;
        ctx.Writer.WriteInteger(s?.Length ?? 0);
    }

    private static void XRange(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a, bool reverse)
    {
        // XRANGE key start end / XREVRANGE key end start.
        var startArg = reverse ? a[3] : a[2];
        var endArg = reverse ? a[2] : a[3];
        if (!ParseBound(ctx, startArg, 0, isStart: true, out var start)) return;
        if (!ParseBound(ctx, endArg, ulong.MaxValue, isStart: false, out var end)) return;
        long count = -1;
        for (int j = 4; j < a.Length; j++)
        {
            if (Args.Is(a[j], "COUNT"u8) && j + 1 < a.Length)
            {
                if (!Args.ReadLong(ctx, a[j + 1], out count)) return;
                if (count < 0) count = 0;
                j++;
            }
            else
            {
                ctx.Writer.WriteRaw(Errors.Syntax);
                return;
            }
        }

        if (!Lookup(ctx, a[1].Span, forWrite: false, out var s)) return;
        if (s is null)
        {
            ctx.Writer.WriteEmptyArray();
            return;
        }

        if (count == 0)
        {
            ctx.Writer.WriteNullArray();
            return;
        }

        var items = (reverse ? s.Log.ReverseRange(start, end, Math.Max(0, count)) : s.Log.Range(start, end, Math.Max(0, count))).ToList();
        ctx.Writer.WriteArrayHeader(items.Count);
        foreach (var e in items) WriteEntry(ctx.Writer, e);
    }

    private static void XDel(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        var ids = new StreamId[a.Length - 2];
        for (int i = 0; i < ids.Length; i++)
        {
            if (!ParseStrict(ctx, a[i + 2], 0, out ids[i])) return;
        }

        if (!Lookup(ctx, a[1].Span, forWrite: true, out var s)) return;
        long deleted = 0;
        if (s is not null)
        {
            foreach (var id in ids)
            {
                if (!s.Log.Remove(id)) continue;
                deleted++;
                if (id > s.MaxDeletedId) s.MaxDeletedId = id;
            }
        }

        if (deleted > 0) ctx.KeyModified(a[1].Span, (int)deleted);
        ctx.Writer.WriteInteger(deleted);
    }

    private static void XTrim(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!Lookup(ctx, a[1].Span, forWrite: true, out var s)) return;
        if (!ParseTrim(ctx, a, xadd: false, out var t)) return;
        if (t.IdIndex != a.Length)
        {
            ctx.Writer.WriteRaw(Errors.Syntax);
            return;
        }

        long removed = s is null ? 0 : Trim(s, t);
        if (removed > 0)
        {
            ctx.Propagate(XTrimName, a[1], MaxLenName, EqName, NumArg(s!.Length));
            ctx.KeyModified(a[1].Span, (int)removed);
        }

        ctx.Writer.WriteInteger(removed);
    }

    private static void XSetId(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!ParseStrict(ctx, a[2], 0, out var id)) return;
        long entriesAdded = -1;
        var maxDeleted = StreamId.Zero;
        for (int i = 3; i < a.Length; i++)
        {
            int more = a.Length - 1 - i;
            if (Args.Is(a[i], "ENTRIESADDED"u8) && more > 0)
            {
                if (!Args.ReadLong(ctx, a[i + 1], out entriesAdded)) return;
                if (entriesAdded < 0)
                {
                    ctx.Writer.WriteError("ERR entries_added must be positive");
                    return;
                }

                i++;
            }
            else if (Args.Is(a[i], "MAXDELETEDID"u8) && more > 0)
            {
                if (!ParseStrict(ctx, a[i + 1], 0, out maxDeleted)) return;
                if (id < maxDeleted)
                {
                    ctx.Writer.WriteError("ERR The ID specified in XSETID is smaller than the provided max_deleted_entry_id");
                    return;
                }

                i++;
            }
            else
            {
                ctx.Writer.WriteRaw(Errors.Syntax);
                return;
            }
        }

        if (!Lookup(ctx, a[1].Span, forWrite: true, out var s)) return;
        if (s is null)
        {
            ctx.Writer.WriteRaw(Errors.NoSuchKey);
            return;
        }

        if (s.Length > 0)
        {
            if (id < s.Log.Last!.Id)
            {
                ctx.Writer.WriteError("ERR The ID specified in XSETID is smaller than the target stream top item");
                return;
            }

            if (entriesAdded != -1 && s.Length > entriesAdded)
            {
                ctx.Writer.WriteError("ERR The entries_added specified in XSETID is smaller than the target stream length");
                return;
            }
        }

        s.LastId = id;
        if (entriesAdded != -1) s.EntriesAdded = entriesAdded;
        if (!maxDeleted.IsZero) s.MaxDeletedId = maxDeleted;
        ctx.KeyModified(a[1].Span);
        ctx.Writer.WriteOk();
    }

    // ------------------------------------------------------------------ XREAD / XREADGROUP

    private static void XRead(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a, bool group)
    {
        string name = group ? "XREADGROUP" : "XREAD";
        long count = 0, block = -1;
        int streamsArg = 0;
        bool noAck = false;
        ReadOnlyMemory<byte> groupName = default, consumerName = default;
        bool haveGroup = false;
        for (int i = 1; i < a.Length; i++)
        {
            int more = a.Length - i - 1;
            if (Args.Is(a[i], "COUNT"u8) && more > 0)
            {
                if (!Args.ReadLong(ctx, a[i + 1], out count)) return;
                if (count < 0) count = 0;
                i++;
            }
            else if (Args.Is(a[i], "BLOCK"u8) && more > 0)
            {
                if (!Args.TryLong(a[i + 1], out block))
                {
                    ctx.Writer.WriteError("ERR timeout is not an integer or out of range");
                    return;
                }

                if (block < 0)
                {
                    ctx.Writer.WriteError("ERR timeout is negative");
                    return;
                }

                i++;
            }
            else if (Args.Is(a[i], "STREAMS"u8) && more > 0)
            {
                streamsArg = i + 1;
                break;
            }
            else if (group && Args.Is(a[i], "GROUP"u8) && more >= 2)
            {
                groupName = a[i + 1];
                consumerName = a[i + 2];
                haveGroup = true;
                i += 2;
            }
            else if (group && Args.Is(a[i], "NOACK"u8))
            {
                noAck = true;
            }
            else if (!group && Args.Is(a[i], "GROUP"u8))
            {
                ctx.Writer.WriteError("ERR The GROUP option is only supported by XREADGROUP. You called XREAD instead.");
                return;
            }
            else
            {
                ctx.Writer.WriteRaw(Errors.Syntax);
                return;
            }
        }

        if (streamsArg == 0)
        {
            ctx.Writer.WriteRaw(Errors.Syntax);
            return;
        }

        int rest = a.Length - streamsArg;
        if (rest % 2 != 0)
        {
            ctx.Writer.WriteError($"ERR Unbalanced {name} list of streams: for each stream key an ID or '$' must be specified.");
            return;
        }

        if (group && !haveGroup)
        {
            ctx.Writer.WriteError("ERR Missing GROUP option for XREADGROUP");
            return;
        }

        int n = rest / 2;
        var streams = new RedisStream?[n];
        var groups = new ConsumerGroup?[n];
        var ids = new StreamId[n];
        var isNew = new bool[n]; // ">" in XREADGROUP
        bool resolvedDollar = false;
        for (int i = 0; i < n; i++)
        {
            var key = a[streamsArg + i];
            var idArg = a[streamsArg + n + i];
            if (!Lookup(ctx, key.Span, forWrite: group, out streams[i])) return;
            if (group)
            {
                groups[i] = streams[i]?.FindGroup(groupName.Span);
                if (groups[i] is null)
                {
                    NoGroup(ctx, key, groupName, " in XREADGROUP with GROUP option");
                    return;
                }
            }

            if (idArg.Length == 1 && idArg.Span[0] == '$')
            {
                if (group)
                {
                    ctx.Writer.WriteError("ERR The $ ID is meaningless in the context of XREADGROUP: you want to read the history of this consumer by specifying a proper ID, or use the > ID to get new messages. The $ ID would just return an empty result set.");
                    return;
                }

                ids[i] = streams[i]?.LastId ?? StreamId.Zero;
                resolvedDollar = true;
                continue;
            }

            if (idArg.Length == 1 && idArg.Span[0] == '>')
            {
                if (!group)
                {
                    ctx.Writer.WriteError("ERR The > ID can be specified only when calling XREADGROUP using the GROUP <group> <consumer> option.");
                    return;
                }

                isNew[i] = true;
                continue;
            }

            if (!ParseStrict(ctx, idArg, 0, out ids[i])) return;
        }

        // Decide what each stream serves before writing anything: a blocked re-run writes only if it serves.
        var serve = new bool[n];
        int served = 0;
        var consumers = new StreamConsumer?[n];
        for (int i = 0; i < n; i++)
        {
            var s = streams[i];
            if (s is null) continue;
            if (group)
            {
                consumers[i] = GetOrCreateConsumer(ctx, groups[i]!, a[streamsArg + i], consumerName, out _);
                consumers[i]!.SeenTime = ctx.Now;
                if (isNew[i])
                {
                    var last = s.Log.Last?.Id;
                    serve[i] = last is { } l && l > groups[i]!.LastDelivered;
                }
                else
                {
                    serve[i] = true; // history: always answered, even when empty
                }
            }
            else
            {
                serve[i] = s.Log.Last is { } last && last.Id > ids[i];
            }

            if (serve[i]) served++;
        }

        if (served == 0)
        {
            if (block >= 0)
            {
                var stored = a.ToArray();
                if (resolvedDollar)
                {
                    // A later re-run must wait for entries after the last ID *now*, not after a newer "$".
                    for (int i = 0; i < n; i++) stored[streamsArg + n + i] = isNew[i] ? stored[streamsArg + n + i] : ids[i].ToBytes();
                }

                ctx.Block(stored, a.Slice(streamsArg, n), block, BlockedNullReply.Array);
                return;
            }

            if (ctx.Serving)
            {
                ctx.WouldBlock = true;
                return;
            }

            ctx.Writer.WriteNullArray();
            return;
        }

        var w = ctx.Writer;
        if (w.IsResp3) w.WriteMapHeader(served);
        else w.WriteArrayHeader(served);
        for (int i = 0; i < n; i++)
        {
            if (!serve[i]) continue;
            var key = a[streamsArg + i];
            if (!w.IsResp3) w.WriteArrayHeader(2);
            w.WriteBulkString(key.Span);
            var s = streams[i]!;
            if (!group)
            {
                ids[i].TryIncrement(out var from);
                var items = s.Log.Range(from, StreamId.Max, count).ToList();
                w.WriteArrayHeader(items.Count);
                foreach (var e in items) WriteEntry(w, e);
            }
            else if (isNew[i])
            {
                DeliverNew(ctx, key, s, groups[i]!, consumers[i]!, count, noAck);
            }
            else
            {
                DeliverHistory(ctx, key, s, groups[i]!, consumers[i]!, ids[i], count);
            }
        }
    }

    /// <summary>XREADGROUP ">": entries after the group's last delivered ID, added to the PEL unless NOACK.</summary>
    private static void DeliverNew(CommandContext ctx, ReadOnlyMemory<byte> key, RedisStream s, ConsumerGroup g, StreamConsumer consumer, long count, bool noAck)
    {
        g.LastDelivered.TryIncrement(out var from);
        var items = s.Log.Range(from, StreamId.Max, count).ToList();
        var w = ctx.Writer;
        w.WriteArrayHeader(items.Count);
        foreach (var e in items)
        {
            if (e.Id > g.LastDelivered)
            {
                if (g.EntriesRead != ConsumerGroup.InvalidEntriesRead && !s.RangeHasTombstones(e.Id, StreamId.Max)) g.EntriesRead++;
                else if (s.EntriesAdded > 0) g.EntriesRead = s.EstimateEntriesRead(e.Id);
                g.LastDelivered = e.Id;
            }

            if (!noAck)
            {
                if (g.Pending.TryGetValue(e.Id, out var p))
                {
                    // Already pending (the group's ID was moved back): it now belongs to this consumer.
                    p.Owner?.Pending.Remove(e.Id);
                    p.Owner = consumer;
                    p.DeliveryTime = ctx.Now;
                    p.DeliveryCount = 1;
                    consumer.Pending.Add(e.Id);
                }
                else
                {
                    p = new PendingEntry(e.Id, consumer, ctx.Now, 1);
                    g.AddPending(p);
                }

                PropagateClaim(ctx, key, g, e.Id, p);
            }

            WriteEntry(w, e);
        }

        if (items.Count > 0)
        {
            consumer.ActiveTime = ctx.Now;
            PropagateGroupId(ctx, key, g);
            ctx.Dirty += items.Count;
        }
    }

    /// <summary>XREADGROUP with an ID: the consumer's own pending entries after it; deleted ones come back as [id, nil].</summary>
    private static void DeliverHistory(CommandContext ctx, ReadOnlyMemory<byte> key, RedisStream s, ConsumerGroup g, StreamConsumer consumer, StreamId after, long count)
    {
        var w = ctx.Writer;
        var ids = new List<StreamId>();
        if (after.TryIncrement(out var from))
        {
            foreach (var id in consumer.Pending.GetViewBetween(from, StreamId.Max))
            {
                ids.Add(id);
                if (count > 0 && ids.Count == count) break;
            }
        }

        w.WriteArrayHeader(ids.Count);
        foreach (var id in ids)
        {
            var e = s.Log.Find(id);
            if (e is null)
            {
                w.WriteArrayHeader(2);
                WriteId(w, id);
                w.WriteNullArray();
            }
            else
            {
                WriteEntry(w, e);
            }

            var p = g.Pending[id];
            p.DeliveryTime = ctx.Now;
            p.DeliveryCount++;
            PropagateClaim(ctx, key, g, id, p);
        }

        if (ids.Count > 0)
        {
            consumer.ActiveTime = ctx.Now;
            ctx.Dirty += ids.Count;
        }
    }

    // ------------------------------------------------------------------ XGROUP

    private static void XGroup(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        var sub = a[1];
        if (Args.Is(sub, "HELP"u8))
        {
            string[] help =
            [
                "XGROUP <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                "CREATE <key> <groupname> <id|$> [option]",
                "    Create a new consumer group. Options are:",
                "    * MKSTREAM",
                "      Create the empty stream if it does not exist.",
                "    * ENTRIESREAD entries_read",
                "      Set the group's entries_read counter (internal use).",
                "CREATECONSUMER <key> <groupname> <consumer>",
                "    Create a new consumer in the specified group.",
                "DELCONSUMER <key> <groupname> <consumer>",
                "    Remove the specified consumer.",
                "DESTROY <key> <groupname>",
                "    Remove the specified group.",
                "SETID <key> <groupname> <id|$> [ENTRIESREAD entries_read]",
                "    Set the current group ID and entries_read counter.",
                "HELP",
                "    Print this help.",
            ];
            ctx.Writer.WriteArrayHeader(help.Length);
            foreach (var line in help) ctx.Writer.WriteSimpleString(line);
            return;
        }

        bool create = Args.Is(sub, "CREATE"u8) && a.Length is >= 5 and <= 8;
        bool setId = Args.Is(sub, "SETID"u8) && a.Length is 5 or 7;
        bool destroy = Args.Is(sub, "DESTROY"u8) && a.Length == 4;
        bool createConsumer = Args.Is(sub, "CREATECONSUMER"u8) && a.Length == 5;
        bool delConsumer = Args.Is(sub, "DELCONSUMER"u8) && a.Length == 5;
        if (!(create || setId || destroy || createConsumer || delConsumer))
        {
            SubcommandError(ctx, sub, "XGROUP", ["CREATE", "SETID", "DESTROY", "CREATECONSUMER", "DELCONSUMER"]);
            return;
        }

        var key = a[2];
        var groupName = a[3];
        bool mkStream = false;
        long entriesRead = ConsumerGroup.InvalidEntriesRead;
        if (create || setId)
        {
            for (int i = 5; i < a.Length; i++)
            {
                if (create && Args.Is(a[i], "MKSTREAM"u8))
                {
                    mkStream = true;
                }
                else if (Args.Is(a[i], "ENTRIESREAD"u8) && i + 1 < a.Length)
                {
                    if (!Args.ReadLong(ctx, a[i + 1], out entriesRead)) return;
                    if (entriesRead < 0 && entriesRead != ConsumerGroup.InvalidEntriesRead)
                    {
                        ctx.Writer.WriteError("ERR value for ENTRIESREAD must be positive or -1");
                        return;
                    }

                    i++;
                }
                else
                {
                    ctx.Writer.WriteError($"ERR unknown subcommand or wrong number of arguments for '{Args.Text(sub)}'. Try XGROUP HELP.");
                    return;
                }
            }
        }

        if (!Lookup(ctx, key.Span, forWrite: true, out var s)) return;
        if (s is null && !(create && mkStream))
        {
            ctx.Writer.WriteError("ERR The XGROUP subcommand requires the key to exist. Note that for CREATE you may want to use the MKSTREAM option to create an empty stream automatically.");
            return;
        }

        ConsumerGroup? g = s?.FindGroup(groupName.Span);
        if (destroy && g is null)
        {
            ctx.Writer.WriteInteger(0);
            return;
        }

        if (!create && g is null)
        {
            NoSuchGroupForKey(ctx, key, groupName);
            return;
        }

        StreamId id = default;
        if (create || setId)
        {
            var idArg = a[4];
            if (idArg.Length == 1 && idArg.Span[0] == '$') id = s?.LastId ?? StreamId.Zero;
            else if (!ParseStrict(ctx, idArg, 0, out id)) return;
        }

        if (create)
        {
            if (g is not null)
            {
                ctx.Writer.WriteError("BUSYGROUP Consumer Group name already exists");
                return;
            }

            if (s is null)
            {
                s = new RedisStream();
                ctx.Db.Add(key.ToArray(), s);
                ctx.KeyModified(key.Span);
            }

            s.Groups.Add(new ConsumerGroup(groupName.ToArray(), id, entriesRead));
            ctx.Dirty++;
            ctx.Writer.WriteOk();
        }
        else if (setId)
        {
            g!.LastDelivered = id;
            g.EntriesRead = entriesRead;
            ctx.Dirty++;
            ctx.Writer.WriteOk();
        }
        else if (destroy)
        {
            s!.Groups.Remove(g!);
            ctx.KeyModified(key.Span); // wakes XREADGROUP waiters, which then get NOGROUP
            ctx.Writer.WriteInteger(1);
        }
        else if (createConsumer)
        {
            if (g!.FindConsumer(a[4].Span) is not null)
            {
                ctx.Writer.WriteInteger(0);
                return;
            }

            g.AddConsumer(new StreamConsumer(a[4].ToArray(), ctx.Now));
            ctx.Dirty++;
            ctx.Writer.WriteInteger(1);
        }
        else
        {
            if (g!.RemoveConsumer(a[4].Span) is not { } c)
            {
                ctx.Writer.WriteInteger(0);
                return;
            }

            long pending = c.Pending.Count;
            foreach (var id2 in c.Pending.ToList()) g.RemovePending(id2);
            ctx.Dirty++;
            ctx.Writer.WriteInteger(pending);
        }
    }

    private static void SubcommandError(CommandContext ctx, ReadOnlyMemory<byte> sub, string command, string[] known)
    {
        string name = Args.Text(sub);
        ctx.Writer.WriteError(known.Contains(name.ToUpperInvariant())
            ? $"ERR unknown subcommand or wrong number of arguments for '{name}'. Try {command} HELP."
            : $"ERR unknown subcommand '{name}'. Try {command} HELP.");
    }

    // ------------------------------------------------------------------ XACK / XPENDING

    private static void XAck(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        var ids = new StreamId[a.Length - 3];
        for (int i = 0; i < ids.Length; i++)
        {
            if (!ParseStrict(ctx, a[i + 3], 0, out ids[i])) return;
        }

        if (!Lookup(ctx, a[1].Span, forWrite: true, out var s)) return;
        var g = s?.FindGroup(a[2].Span);
        long acked = 0;
        if (g is not null)
        {
            foreach (var id in ids)
            {
                if (g.RemovePending(id)) acked++;
            }
        }

        ctx.Dirty += acked;
        ctx.Writer.WriteInteger(acked);
    }

    private static void XPending(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        bool summary = a.Length == 3;
        long minIdle = 0, count = 0;
        StreamId start = StreamId.Zero, end = StreamId.Max;
        ReadOnlyMemory<byte>? consumerName = null;
        if (!summary)
        {
            if (a.Length < 6 || a.Length > 9)
            {
                ctx.Writer.WriteRaw(Errors.Syntax);
                return;
            }

            int at = 3;
            if (Args.Is(a[3], "IDLE"u8))
            {
                if (!Args.ReadLong(ctx, a[4], out minIdle)) return;
                if (a.Length < 8)
                {
                    ctx.Writer.WriteRaw(Errors.Syntax);
                    return;
                }

                at += 2;
            }

            if (at + 3 < a.Length - 1)
            {
                ctx.Writer.WriteRaw(Errors.Syntax);
                return;
            }

            if (!Args.ReadLong(ctx, a[at + 2], out count)) return;
            if (count < 0) count = 0;
            if (!ParseBound(ctx, a[at], 0, isStart: true, out start)) return;
            if (!ParseBound(ctx, a[at + 1], ulong.MaxValue, isStart: false, out end)) return;
            if (at + 3 < a.Length) consumerName = a[at + 3];
        }

        if (!Lookup(ctx, a[1].Span, forWrite: false, out var s)) return;
        var g = s?.FindGroup(a[2].Span);
        if (g is null)
        {
            NoGroup(ctx, a[1], a[2]);
            return;
        }

        var w = ctx.Writer;
        if (summary)
        {
            w.WriteArrayHeader(4);
            w.WriteInteger(g.PendingOrder.Count);
            if (g.PendingOrder.Count == 0)
            {
                w.WriteNull();
                w.WriteNull();
                w.WriteNullArray();
                return;
            }

            WriteId(w, g.PendingOrder.Min);
            WriteId(w, g.PendingOrder.Max);
            var owners = g.Consumers.Where(c => c.Pending.Count > 0).ToList();
            w.WriteArrayHeader(owners.Count);
            foreach (var c in owners)
            {
                w.WriteArrayHeader(2);
                w.WriteBulkString(c.Name);
                w.WriteBulkString(c.Pending.Count);
            }

            return;
        }

        IEnumerable<StreamId> source;
        if (consumerName is { } cn)
        {
            if (g.FindConsumer(cn.Span) is not { } c)
            {
                w.WriteEmptyArray();
                return;
            }

            source = start <= end ? c.Pending.GetViewBetween(start, end) : [];
        }
        else
        {
            source = start <= end ? g.PendingOrder.GetViewBetween(start, end) : [];
        }

        var rows = new List<PendingEntry>();
        if (count > 0)
        {
            foreach (var id in source)
            {
                var p = g.Pending[id];
                if (minIdle > 0 && ctx.Now - p.DeliveryTime < minIdle) continue;
                rows.Add(p);
                if (rows.Count == count) break;
            }
        }

        w.WriteArrayHeader(rows.Count);
        foreach (var p in rows)
        {
            w.WriteArrayHeader(4);
            WriteId(w, p.Id);
            w.WriteBulkString(p.Owner!.Name);
            w.WriteInteger(Math.Max(0, ctx.Now - p.DeliveryTime));
            w.WriteInteger(p.DeliveryCount);
        }
    }

    // ------------------------------------------------------------------ XCLAIM / XAUTOCLAIM

    private static void XClaim(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!Lookup(ctx, a[1].Span, forWrite: true, out var s)) return;
        var g = s?.FindGroup(a[2].Span);
        if (g is null)
        {
            NoGroup(ctx, a[1], a[2]);
            return;
        }

        if (!Args.TryLong(a[4], out long minIdle))
        {
            ctx.Writer.WriteError("ERR Invalid min-idle-time argument for XCLAIM");
            return;
        }

        if (minIdle < 0) minIdle = 0;
        var ids = new List<StreamId>();
        int j = 5;
        for (; j < a.Length; j++)
        {
            if (!StreamId.TryParse(a[j].Span, 0, out var id, allowAutoSeq: false, out _)) break;
            ids.Add(id);
        }

        long now = ctx.Now, deliveryTime = -1, retryCount = -1;
        bool force = false, justId = false;
        StreamId lastId = StreamId.Zero;
        for (; j < a.Length; j++)
        {
            int more = a.Length - 1 - j;
            if (Args.Is(a[j], "FORCE"u8))
            {
                force = true;
            }
            else if (Args.Is(a[j], "JUSTID"u8))
            {
                justId = true;
            }
            else if (Args.Is(a[j], "IDLE"u8) && more > 0)
            {
                if (!Args.TryLong(a[++j], out long idle))
                {
                    ctx.Writer.WriteError("ERR Invalid IDLE option argument for XCLAIM");
                    return;
                }

                deliveryTime = now - idle;
            }
            else if (Args.Is(a[j], "TIME"u8) && more > 0)
            {
                if (!Args.TryLong(a[++j], out deliveryTime))
                {
                    ctx.Writer.WriteError("ERR Invalid TIME option argument for XCLAIM");
                    return;
                }
            }
            else if (Args.Is(a[j], "RETRYCOUNT"u8) && more > 0)
            {
                if (!Args.TryLong(a[++j], out retryCount))
                {
                    ctx.Writer.WriteError("ERR Invalid RETRYCOUNT option argument for XCLAIM");
                    return;
                }
            }
            else if (Args.Is(a[j], "LASTID"u8) && more > 0)
            {
                if (!ParseStrict(ctx, a[++j], 0, out lastId)) return;
            }
            else
            {
                ctx.Writer.WriteError($"ERR Unrecognized XCLAIM option '{Args.Text(a[j])}'");
                return;
            }
        }

        if (deliveryTime != -1)
        {
            // Bogus times (negative, in the future) become "now", as in Redis.
            if (deliveryTime < 0 || deliveryTime > now) deliveryTime = now;
        }
        else
        {
            deliveryTime = now;
        }

        bool propagateLastId = false;
        if (lastId > g.LastDelivered)
        {
            g.LastDelivered = lastId;
            propagateLastId = true;
        }

        var key = a[1];
        StreamConsumer? consumer = null;
        var replies = new List<(StreamId Id, StreamEntry? Entry)>();
        foreach (var id in ids)
        {
            g.Pending.TryGetValue(id, out var p);
            var entry = s!.Log.Find(id);
            if (entry is null)
            {
                if (p is not null)
                {
                    // The entry was deleted: drop it from the PEL (replicas do the same on this XCLAIM).
                    PropagateClaim(ctx, key, g, id, p);
                    g.RemovePending(id);
                    propagateLastId = false;
                    ctx.Dirty++;
                }

                continue;
            }

            if (force && p is null)
            {
                p = new PendingEntry(id, null, now, 0);
                g.AddPending(p);
            }

            if (p is null) continue;
            if (p.Owner is not null && minIdle > 0 && now - p.DeliveryTime < minIdle) continue;
            consumer ??= GetOrCreateConsumer(ctx, g, key, a[3], out _);
            if (p.Owner != consumer)
            {
                p.Owner?.Pending.Remove(id);
                p.Owner = consumer;
                consumer.Pending.Add(id);
            }

            p.DeliveryTime = deliveryTime;
            if (retryCount >= 0) p.DeliveryCount = retryCount;
            else if (!justId) p.DeliveryCount++;
            consumer.ActiveTime = now;
            replies.Add((id, entry));
            PropagateClaim(ctx, key, g, id, p);
            propagateLastId = false;
            ctx.Dirty++;
        }

        if (propagateLastId)
        {
            PropagateGroupId(ctx, key, g);
            ctx.Dirty++;
        }

        var w = ctx.Writer;
        w.WriteArrayHeader(replies.Count);
        foreach (var (id, entry) in replies)
        {
            if (justId) WriteId(w, id);
            else WriteEntry(w, entry!);
        }
    }

    private static void XAutoClaim(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!Lookup(ctx, a[1].Span, forWrite: true, out var s)) return;
        var g = s?.FindGroup(a[2].Span);
        if (g is null)
        {
            NoGroup(ctx, a[1], a[2]);
            return;
        }

        if (!Args.TryLong(a[4], out long minIdle))
        {
            ctx.Writer.WriteError("ERR Invalid min-idle-time argument for XAUTOCLAIM");
            return;
        }

        if (minIdle < 0) minIdle = 0;
        if (!ParseBound(ctx, a[5], 0, isStart: true, out var start)) return;
        long count = 100;
        bool justId = false;
        for (int j = 6; j < a.Length; j++)
        {
            int more = a.Length - 1 - j;
            if (Args.Is(a[j], "COUNT"u8) && more > 0)
            {
                if (!Args.ReadLong(ctx, a[j + 1], out count)) return;
                if (count < 1 || count > long.MaxValue / 10)
                {
                    ctx.Writer.WriteError("ERR COUNT must be > 0");
                    return;
                }

                j++;
            }
            else if (Args.Is(a[j], "JUSTID"u8))
            {
                justId = true;
            }
            else
            {
                ctx.Writer.WriteRaw(Errors.Syntax);
                return;
            }
        }

        var key = a[1];
        long now = ctx.Now;
        var consumer = GetOrCreateConsumer(ctx, g, key, a[3], out _);
        consumer.SeenTime = now;
        long attempts = count * 10;
        var claimed = new List<(StreamId Id, StreamEntry Entry)>();
        var deleted = new List<StreamId>();
        var candidates = g.PendingOrder.GetViewBetween(start, StreamId.Max).ToList();
        int idx = 0;
        for (; idx < candidates.Count && attempts > 0 && count > 0; idx++, attempts--)
        {
            var id = candidates[idx];
            var p = g.Pending[id];
            var entry = s!.Log.Find(id);
            if (entry is null)
            {
                PropagateClaim(ctx, key, g, id, p);
                g.RemovePending(id);
                deleted.Add(id);
                ctx.Dirty++;
                count--;
                continue;
            }

            if (minIdle > 0 && now - p.DeliveryTime < minIdle) continue;
            if (p.Owner != consumer)
            {
                p.Owner?.Pending.Remove(id);
                p.Owner = consumer;
                consumer.Pending.Add(id);
            }

            p.DeliveryTime = now;
            if (!justId) p.DeliveryCount++;
            claimed.Add((id, entry));
            count--;
            PropagateClaim(ctx, key, g, id, p);
            ctx.Dirty++;
        }

        if (claimed.Count > 0) consumer.ActiveTime = now;
        var next = idx < candidates.Count ? candidates[idx] : StreamId.Zero;
        var w = ctx.Writer;
        w.WriteArrayHeader(3);
        WriteId(w, next);
        w.WriteArrayHeader(claimed.Count);
        foreach (var (id, entry) in claimed)
        {
            if (justId) WriteId(w, id);
            else WriteEntry(w, entry);
        }

        w.WriteArrayHeader(deleted.Count);
        foreach (var id in deleted) WriteId(w, id);
    }

    // ------------------------------------------------------------------ XINFO

    private static void XInfo(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        var sub = a[1];
        var w = ctx.Writer;
        if (Args.Is(sub, "HELP"u8))
        {
            string[] help =
            [
                "XINFO <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                "CONSUMERS <key> <groupname>",
                "    Show consumers of <groupname>.",
                "GROUPS <key>",
                "    Show the stream consumer groups.",
                "STREAM <key> [FULL [COUNT <count>]",
                "    Show information about the stream.",
                "HELP",
                "    Print this help.",
            ];
            w.WriteArrayHeader(help.Length);
            foreach (var line in help) w.WriteSimpleString(line);
            return;
        }

        bool stream = Args.Is(sub, "STREAM"u8) && a.Length >= 3;
        bool groups = Args.Is(sub, "GROUPS"u8) && a.Length == 3;
        bool consumers = Args.Is(sub, "CONSUMERS"u8) && a.Length == 4;
        if (!(stream || groups || consumers))
        {
            SubcommandError(ctx, sub, "XINFO", ["STREAM", "GROUPS", "CONSUMERS"]);
            return;
        }

        bool full = false;
        long count = 10;
        if (stream && a.Length > 3)
        {
            if (!Args.Is(a[3], "FULL"u8) || (a.Length != 4 && a.Length != 6) || (a.Length == 6 && !Args.Is(a[4], "COUNT"u8)))
            {
                w.WriteRaw(Errors.Syntax);
                return;
            }

            full = true;
            if (a.Length == 6)
            {
                if (!Args.ReadLong(ctx, a[5], out count)) return;
                if (count < 0) count = 10;
            }
        }

        if (!Lookup(ctx, a[2].Span, forWrite: false, out var s)) return;
        if (s is null)
        {
            w.WriteRaw(Errors.NoSuchKey);
            return;
        }

        long now = ctx.Now;
        if (consumers)
        {
            var g = s.FindGroup(a[3].Span);
            if (g is null)
            {
                NoSuchGroupForKey(ctx, a[2], a[3]);
                return;
            }

            w.WriteArrayHeader(g.ConsumerCount);
            foreach (var c in g.Consumers)
            {
                w.WriteMapHeader(4);
                w.WriteBulkString("name"u8);
                w.WriteBulkString(c.Name);
                w.WriteBulkString("pending"u8);
                w.WriteInteger(c.Pending.Count);
                w.WriteBulkString("idle"u8);
                w.WriteInteger(Math.Max(0, now - c.SeenTime));
                w.WriteBulkString("inactive"u8);
                w.WriteInteger(c.ActiveTime < 0 ? -1 : Math.Max(0, now - c.ActiveTime));
            }

            return;
        }

        if (groups)
        {
            w.WriteArrayHeader(s.Groups.Count);
            foreach (var g in s.Groups)
            {
                w.WriteMapHeader(6);
                w.WriteBulkString("name"u8);
                w.WriteBulkString(g.Name);
                w.WriteBulkString("consumers"u8);
                w.WriteInteger(g.ConsumerCount);
                w.WriteBulkString("pending"u8);
                w.WriteInteger(g.PendingOrder.Count);
                w.WriteBulkString("last-delivered-id"u8);
                WriteId(w, g.LastDelivered);
                w.WriteBulkString("entries-read"u8);
                if (g.EntriesRead == ConsumerGroup.InvalidEntriesRead) w.WriteNull();
                else w.WriteInteger(g.EntriesRead);
                w.WriteBulkString("lag"u8);
                if (s.Lag(g) is { } lag) w.WriteInteger(lag);
                else w.WriteNull();
            }

            return;
        }

        w.WriteMapHeader(full ? 9 : 10);
        w.WriteBulkString("length"u8);
        w.WriteInteger(s.Length);
        w.WriteBulkString("radix-tree-keys"u8);
        w.WriteInteger(s.Log.ChunkCount);
        w.WriteBulkString("radix-tree-nodes"u8);
        w.WriteInteger(s.Log.ChunkCount + 1);
        w.WriteBulkString("last-generated-id"u8);
        WriteId(w, s.LastId);
        w.WriteBulkString("max-deleted-entry-id"u8);
        WriteId(w, s.MaxDeletedId);
        w.WriteBulkString("entries-added"u8);
        w.WriteInteger(s.EntriesAdded);
        w.WriteBulkString("recorded-first-entry-id"u8);
        WriteId(w, s.FirstId);
        if (!full)
        {
            w.WriteBulkString("groups"u8);
            w.WriteInteger(s.Groups.Count);
            w.WriteBulkString("first-entry"u8);
            if (s.Log.First is { } first) WriteEntry(w, first);
            else w.WriteNull();
            w.WriteBulkString("last-entry"u8);
            if (s.Log.Last is { } last) WriteEntry(w, last);
            else w.WriteNull();
            return;
        }

        var entries = s.Log.Range(StreamId.Zero, StreamId.Max, count).ToList();
        w.WriteBulkString("entries"u8);
        w.WriteArrayHeader(entries.Count);
        foreach (var e in entries) WriteEntry(w, e);
        w.WriteBulkString("groups"u8);
        w.WriteArrayHeader(s.Groups.Count);
        foreach (var g in s.Groups)
        {
            w.WriteMapHeader(7);
            w.WriteBulkString("name"u8);
            w.WriteBulkString(g.Name);
            w.WriteBulkString("last-delivered-id"u8);
            WriteId(w, g.LastDelivered);
            w.WriteBulkString("entries-read"u8);
            if (g.EntriesRead == ConsumerGroup.InvalidEntriesRead) w.WriteNull();
            else w.WriteInteger(g.EntriesRead);
            w.WriteBulkString("lag"u8);
            if (s.Lag(g) is { } lag) w.WriteInteger(lag);
            else w.WriteNull();
            w.WriteBulkString("pel-count"u8);
            w.WriteInteger(g.PendingOrder.Count);
            var pel = g.PendingOrder.Take(count == 0 ? int.MaxValue : (int)Math.Min(count, int.MaxValue)).ToList();
            w.WriteBulkString("pending"u8);
            w.WriteArrayHeader(pel.Count);
            foreach (var id in pel)
            {
                var p = g.Pending[id];
                w.WriteArrayHeader(4);
                WriteId(w, id);
                w.WriteBulkString(p.Owner!.Name);
                w.WriteInteger(p.DeliveryTime);
                w.WriteInteger(p.DeliveryCount);
            }

            w.WriteBulkString("consumers"u8);
            w.WriteArrayHeader(g.ConsumerCount);
            foreach (var c in g.Consumers)
            {
                w.WriteMapHeader(5);
                w.WriteBulkString("name"u8);
                w.WriteBulkString(c.Name);
                w.WriteBulkString("seen-time"u8);
                w.WriteInteger(c.SeenTime);
                w.WriteBulkString("active-time"u8);
                w.WriteInteger(c.ActiveTime);
                w.WriteBulkString("pel-count"u8);
                w.WriteInteger(c.Pending.Count);
                var mine = c.Pending.Take(count == 0 ? int.MaxValue : (int)Math.Min(count, int.MaxValue)).ToList();
                w.WriteBulkString("pending"u8);
                w.WriteArrayHeader(mine.Count);
                foreach (var id in mine)
                {
                    var p = g.Pending[id];
                    w.WriteArrayHeader(3);
                    WriteId(w, id);
                    w.WriteInteger(p.DeliveryTime);
                    w.WriteInteger(p.DeliveryCount);
                }
            }
        }
    }
}
