using RedisClone.Storage;
using static RedisClone.Commands.CommandFlags;

namespace RedisClone.Commands;

public static class PubSubCommands
{
    public static void Register(CommandTable t)
    {
        t.Add("subscribe", -2, PubSub | Global, 0, 0, 0, (c, a) => Sub(c, a, pattern: false));
        t.Add("psubscribe", -2, PubSub | Global, 0, 0, 0, (c, a) => Sub(c, a, pattern: true));
        t.Add("unsubscribe", -1, PubSub | Global, 0, 0, 0, (c, a) => Unsub(c, a, pattern: false));
        t.Add("punsubscribe", -1, PubSub | Global, 0, 0, 0, (c, a) => Unsub(c, a, pattern: true));
        t.Add("publish", 3, PubSub | Fast | Global, 0, 0, 0, Publish);
        t.Add("pubsub", -2, PubSub | Global, 0, 0, 0, PubSubCmd);
    }

    private static void Confirm(CommandContext ctx, ReadOnlySpan<byte> kind, ReadOnlySpan<byte> name, bool isNull, int count)
    {
        var w = ctx.Writer;
        w.WritePushHeader(3);
        w.WriteBulkString(kind);
        if (isNull) w.WriteNull();
        else w.WriteBulkString(name);
        w.WriteInteger(count);
    }

    private static void Sub(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a, bool pattern)
    {
        var hub = ctx.Server.PubSub;
        for (int i = 1; i < a.Length; i++)
        {
            int count = pattern ? hub.PSubscribe(ctx.Client, a[i].Span) : hub.Subscribe(ctx.Client, a[i].Span);
            Confirm(ctx, pattern ? "psubscribe"u8 : "subscribe"u8, a[i].Span, false, count);
        }
    }

    private static void Unsub(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a, bool pattern)
    {
        var hub = ctx.Server.PubSub;
        var kind = pattern ? "punsubscribe"u8 : "unsubscribe"u8;
        if (a.Length == 1)
        {
            // No arguments: leave everything, one confirmation per subscription (or one with nil).
            var all = (pattern ? ctx.Client.Patterns : ctx.Client.Channels).ToArray();
            if (all.Length == 0) Confirm(ctx, kind, default, true, ctx.Client.SubscriptionCount);
            foreach (var name in all)
            {
                int count = pattern ? hub.PUnsubscribe(ctx.Client, name) : hub.Unsubscribe(ctx.Client, name);
                Confirm(ctx, kind, name, false, count);
            }

            return;
        }

        for (int i = 1; i < a.Length; i++)
        {
            int count = pattern ? hub.PUnsubscribe(ctx.Client, a[i].Span) : hub.Unsubscribe(ctx.Client, a[i].Span);
            Confirm(ctx, kind, a[i].Span, false, count);
        }
    }

    private static void Publish(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        int receivers = ctx.Server.PubSub.Publish(a[1].Span, a[2].Span);
        ctx.Writer.WriteInteger(receivers);
        // Replicas need PUBLISH too so their subscribers see messages (Redis propagates it).
        ctx.Dirty++;
    }

    private static void PubSubCmd(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        var hub = ctx.Server.PubSub;
        var w = ctx.Writer;
        if (Args.Is(a[1], "CHANNELS"u8))
        {
            if (a.Length > 3) { w.WriteError(Errors.WrongArgs("pubsub|channels")); return; }
            byte[]? pattern = a.Length == 3 ? a[2].ToArray() : null;
            var list = hub.Channels.Where(c => pattern is null || GlobMatcher.IsMatch(pattern, c)).ToList();
            w.WriteArrayHeader(list.Count);
            foreach (var c in list) w.WriteBulkString(c);
        }
        else if (Args.Is(a[1], "NUMSUB"u8))
        {
            w.WriteMapHeader(a.Length - 2);
            for (int i = 2; i < a.Length; i++)
            {
                w.WriteBulkString(a[i].Span);
                w.WriteInteger(hub.SubscriberCount(a[i].Span));
            }
        }
        else if (Args.Is(a[1], "NUMPAT"u8))
        {
            if (a.Length != 2) { w.WriteError(Errors.WrongArgs("pubsub|numpat")); return; }
            w.WriteInteger(hub.PatternCount);
        }
        else
        {
            w.WriteError($"ERR unknown subcommand '{Args.Text(a[1])}'. Try PUBSUB HELP.");
        }
    }
}
