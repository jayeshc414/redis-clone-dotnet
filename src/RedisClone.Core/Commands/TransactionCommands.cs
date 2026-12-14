using RedisClone.Server;
using static RedisClone.Commands.CommandFlags;

namespace RedisClone.Commands;

/// <summary>
/// MULTI/EXEC/DISCARD/WATCH. Atomicity comes from the execution model, not from locks: EXEC runs
/// every queued command back-to-back on the shard's single thread, so no other client can interleave.
/// WATCH adds optimistic concurrency (check-and-set) on top.
/// </summary>
public static class TransactionCommands
{
    public static void Register(CommandTable t)
    {
        t.Add("multi", 1, Fast | NoMulti, 0, 0, 0, Multi);
        t.Add("exec", 1, NoMulti | Global, 0, 0, 0, Exec);
        t.Add("discard", 1, Fast | NoMulti | Global, 0, 0, 0, Discard);
        t.Add("watch", -2, Fast | NoMulti, 1, -1, 1, Watch);
        t.Add("unwatch", 1, Fast | NoMulti | Global, 0, 0, 0, Unwatch);
    }

    private static void Multi(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        var tx = ctx.Client.Transaction ??= new TransactionState();
        if (tx.InMulti)
        {
            ctx.Writer.WriteError("ERR MULTI calls can not be nested");
            return;
        }

        tx.InMulti = true;
        tx.Aborted = false;
        tx.Queued.Clear();
        ctx.Writer.WriteOk();
    }

    private static void Reset(CommandContext ctx)
    {
        var tx = ctx.Client.Transaction!;
        tx.InMulti = false;
        tx.Aborted = false;
        tx.Queued.Clear();
        foreach (var shard in ctx.Server.Executor.Shards) shard.Watches.UnwatchAll(ctx.Client);
    }

    private static void Exec(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        var tx = ctx.Client.Transaction;
        if (tx is not { InMulti: true })
        {
            ctx.Writer.WriteError("ERR EXEC without MULTI");
            return;
        }

        if (tx.Aborted)
        {
            Reset(ctx);
            ctx.Writer.WriteError("EXECABORT Transaction discarded because of previous errors.");
            return;
        }

        if (tx.Dirty)
        {
            // A watched key changed after WATCH: abort with a null reply (optimistic locking failed).
            Reset(ctx);
            ctx.Writer.WriteNullArray();
            return;
        }

        var queued = tx.Queued.ToArray();
        var client = ctx.Client;
        long now = ctx.Now;
        Reset(ctx); // unwatch before running: our own writes must not mark us dirty

        // Capture what the queued commands propagate and wrap it in MULTI/EXEC, so AOF replay and
        // replicas apply the transaction atomically too.
        var server = ctx.Server;
        var outer = server.Propagator;
        var buffer = outer is null ? null : new BufferingPropagator();
        if (buffer is not null) server.Propagator = buffer;
        client.InExec = true;
        try
        {
            ctx.Writer.WriteArrayHeader(queued.Length);
            foreach (var args in queued)
            {
                // Errors inside EXEC (e.g. WRONGTYPE) are per-command replies; the rest still run (no rollback).
                // EXEC is Global: with sharding every shard is paused, so each command runs on its key's shard.
                server.Executor.ExecuteInline(client, args, now);
            }
        }
        finally
        {
            client.InExec = false;
            if (buffer is not null) server.Propagator = outer;
        }

        if (buffer is { Commands.Count: > 0 })
        {
            outer!.Propagate(buffer.Commands[0].Db, ["MULTI"u8.ToArray()]);
            foreach (var (db, cmd) in buffer.Commands) outer.Propagate(db, cmd);
            outer.Propagate(buffer.Commands[^1].Db, ["EXEC"u8.ToArray()]);
        }

        // Clients blocked on keys the transaction pushed to are served now, after the whole transaction
        // (EXEC is Global, so every shard is paused and can be served from here).
        foreach (var shard in server.Executor.Shards)
        {
            if (shard.Blocking.HasReady) shard.ServeBlocked(now);
        }

        // The nested Call()s re-pointed the shared context; make sure EXEC itself propagates nothing.
        ctx.Dirty = 0;
        ctx.PropagateOverride = null;
    }

    private static void Discard(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (ctx.Client.Transaction is not { InMulti: true })
        {
            ctx.Writer.WriteError("ERR DISCARD without MULTI");
            return;
        }

        Reset(ctx);
        ctx.Writer.WriteOk();
    }

    private static void Watch(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (ctx.Client.Transaction is { InMulti: true })
        {
            ctx.Writer.WriteError("ERR WATCH inside MULTI is not allowed");
            return;
        }

        // Each key is watched on the shard that owns it (with sharding, the executor pauses those shards).
        for (int i = 1; i < a.Length; i++) ctx.Server.Executor.ShardFor(a[i].Span).Watches.Watch(ctx.Client, ctx.Client.DbIndex, a[i].Span);
        ctx.Writer.WriteOk();
    }

    private static void Unwatch(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        foreach (var shard in ctx.Server.Executor.Shards) shard.Watches.UnwatchAll(ctx.Client);
        ctx.Writer.WriteOk();
    }

    private sealed class BufferingPropagator : ICommandPropagator
    {
        public List<(int Db, ReadOnlyMemory<byte>[] Args)> Commands { get; } = [];

        public void Propagate(int db, ReadOnlySpan<ReadOnlyMemory<byte>> args)
        {
            var copy = new ReadOnlyMemory<byte>[args.Length];
            for (int i = 0; i < args.Length; i++) copy[i] = args[i].ToArray();
            Commands.Add((db, copy));
        }
    }
}
