using RedisClone.Persistence;
using static RedisClone.Commands.CommandFlags;

namespace RedisClone.Commands;

public static class PersistenceCommands
{
    public static void Register(CommandTable t)
    {
        t.Add("save", 1, Admin | NoMulti | Global, 0, 0, 0, Save);
        t.Add("bgsave", -1, Admin | NoMulti | Global, 0, 0, 0, BgSave);
        t.Add("bgrewriteaof", 1, Admin | NoMulti | Global, 0, 0, 0, BgRewriteAof);
        t.Add("lastsave", 1, Fast | Global, 0, 0, 0, LastSave);
        t.Add("shutdown", -1, Admin | NoMulti | Global | NoAuth, 0, 0, 0, Shutdown);
    }

    private static PersistenceManager? Get(CommandContext ctx)
    {
        var p = ctx.Server.Persistence;
        if (p is null) ctx.Writer.WriteError("ERR persistence is not available in this context");
        return p;
    }

    private static void Save(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (Get(ctx) is not { } p) return;
        if (p.BackgroundSaveInProgress)
        {
            ctx.Writer.WriteError("ERR Background save already in progress");
            return;
        }

        try
        {
            p.Save();
            ctx.Writer.WriteOk();
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            ctx.Writer.WriteError($"ERR {ex.Message}");
        }
    }

    private static void BgSave(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (Get(ctx) is not { } p) return;
        if (a.Length > 2 || (a.Length == 2 && !Args.Is(a[1], "SCHEDULE"u8)))
        {
            ctx.Writer.WriteRaw(Errors.Syntax);
            return;
        }

        // SCHEDULE exists because Redis cannot fork twice; we can run BGSAVE next to a rewrite.
        if (p.BackgroundSave() is { } err) ctx.Writer.WriteError(err);
        else ctx.Writer.WriteSimpleString("Background saving started");
    }

    private static void BgRewriteAof(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (Get(ctx) is not { } p) return;
        if (p.BackgroundRewrite() is { } err) ctx.Writer.WriteError(err);
        else ctx.Writer.WriteSimpleString("Background append only file rewriting started");
    }

    private static void LastSave(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (Get(ctx) is not { } p) return;
        ctx.Writer.WriteInteger(p.LastSaveUnixSeconds);
    }

    /// <summary>SHUTDOWN [NOSAVE|SAVE] [NOW] [FORCE] [ABORT]: replies only on error (the connection just closes).</summary>
    private static void Shutdown(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!ctx.Client.Authenticated)
        {
            ctx.Writer.WriteRaw(Errors.NoAuth);
            return;
        }

        bool? save = null;
        for (int i = 1; i < a.Length; i++)
        {
            if (Args.Is(a[i], "NOSAVE"u8)) save = false;
            else if (Args.Is(a[i], "SAVE"u8)) save = true;
            else if (Args.Is(a[i], "NOW"u8) || Args.Is(a[i], "FORCE"u8)) { }
            else
            {
                ctx.Writer.WriteRaw(Errors.Syntax);
                return;
            }
        }

        if (ctx.Server.RequestShutdown is not { } request)
        {
            ctx.Writer.WriteError("ERR shutdown is not available in this context");
            return;
        }

        if (ctx.Server.Persistence is { } p) p.ShutdownSaveOverride = save;
        ctx.Client.CloseRequested = true;
        request();
    }
}
