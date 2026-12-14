using System.Diagnostics;
using System.Text;
using RedisClone.Commands;
using RedisClone.Protocol;
using RedisClone.Storage;

namespace RedisClone.Server;

/// <summary>
/// A keyspace partition plus the logic to run commands against it. Exactly one thread executes on a
/// shard at a time, so nothing inside needs locks. In single mode there is one shard holding every key.
/// </summary>
public sealed class Shard
{
    private const int OpsSamples = 16;
    private readonly ServerState _server;
    private readonly CommandContext _ctx;
    private readonly long[] _opsSamples = new long[OpsSamples];
    private int _opsSampleIndex;
    private long _lastSampleCommands;
    private long _lastSampleTicks = Environment.TickCount64;

    public Shard(ServerState server, int index)
    {
        _server = server;
        Index = index;
        Databases = new Database[server.Config.Databases];
        for (int i = 0; i < Databases.Length; i++)
        {
            Databases[i] = new Database(i);
            // An expired key disappears on the primary; the AOF and replicas must see an explicit DEL
            // (they never expire keys on their own, or replay order would depend on the clock).
            Databases[i].KeyExpired = OnKeyExpired;
        }
        _ctx = new CommandContext(server, this);
        Watches = new WatchRegistry(Databases);
        Blocking = new BlockingRegistry(Databases);
        CommandStats = new CommandStat[server.Commands.IdLimit];
    }

    public WatchRegistry Watches { get; }

    /// <summary>Clients blocked on keys of this shard (BLPOP, BZPOPMIN, XREAD BLOCK...).</summary>
    public BlockingRegistry Blocking { get; }

    /// <summary>Calls and time per command (indexed by <see cref="CommandDef.Id"/>), summed by INFO.</summary>
    public CommandStat[] CommandStats { get; }

    private static readonly ReadOnlyMemory<byte> DelName = "DEL"u8.ToArray();

    private void OnKeyExpired(Database db, byte[] key)
    {
        _server.AddDirty(1);
        _server.Propagator?.Propagate(db.Index, [DelName, key]);
    }

    public int Index { get; }

    public Database[] Databases { get; }

    public Random Random { get; } = new();

    public long CommandsProcessed { get; private set; }

    public long KeyspaceHits { get; set; }

    public long KeyspaceMisses { get; set; }

    /// <summary>Managed thread id of the owning executor thread (debug assertions).</summary>
    public int OwnerThreadId { get; set; }

    public long InstantaneousOpsPerSec
    {
        get
        {
            long sum = 0;
            foreach (var s in _opsSamples) sum += s;
            return sum / OpsSamples;
        }
    }

    /// <summary>Executes a whole batch under the client's output lock (one lock round-trip per batch).</summary>
    public void ExecuteBatch(ClientSession client, RequestBatch batch, bool endTurn = true) =>
        ExecuteBatch(client, batch, 0, batch.Count, endTurn);

    /// <summary>Executes commands [start, start+count) of the batch (the sharded executor splits batches).</summary>
    public void ExecuteBatch(ClientSession client, RequestBatch batch, int start, int count, bool endTurn = true)
    {
        long now = _server.NowMs;
        lock (client.OutputLock)
        {
            for (int i = start; i < start + count; i++)
            {
                Execute(client, batch[i], now);
                if (client.CloseRequested) break;
            }
        }

        if (endTurn) EndTurn();
    }

    /// <summary>
    /// Like Redis' beforeSleep: make every write of this turn durable (AOF write, fsync under
    /// <c>always</c>) and wake subscribers. Replies of the turn must only be released after this, so a
    /// client never sees an acknowledgement for a write the AOF has not received. The executor calls it
    /// once per group of batches: one fsync covers many clients (group commit).
    /// </summary>
    public void EndTurn()
    {
        _server.Propagator?.FlushBatch();
        _server.Unblocks.Drain(); // served blocked clients see their pop only once it is durable too
        _server.PubSub.FlushPending();
    }

    /// <summary>Validates and runs one command (or queues it inside MULTI).</summary>
    public void Execute(ClientSession client, ReadOnlySpan<ReadOnlyMemory<byte>> args, long now)
    {
        var w = client.Writer;
        var def = _server.Commands.Find(args[0].Span);
        var tx = client.Transaction;

        if (def is null)
        {
            if (tx is { InMulti: true }) tx.Aborted = true;
            w.WriteError(UnknownCommandMessage(args));
            return;
        }

        if (!def.CheckArity(args.Length))
        {
            if (tx is { InMulti: true }) tx.Aborted = true;
            w.WriteError(Errors.WrongArgs(def.Name));
            return;
        }

        if (!client.Authenticated && (def.Flags & CommandFlags.NoAuth) == 0)
        {
            if (tx is { InMulti: true }) tx.Aborted = true;
            w.WriteRaw(Errors.NoAuth);
            return;
        }

        if (tx is { InMulti: true } && (def.Flags & CommandFlags.NoMulti) == 0)
        {
            var copy = new ReadOnlyMemory<byte>[args.Length];
            for (int i = 0; i < args.Length; i++) copy[i] = args[i].ToArray();
            tx.Queued.Add(copy);
            w.WriteQueued();
            return;
        }

        if (client.SubscriptionCount > 0 && !w.IsResp3 && (def.Flags & CommandFlags.PubSub) == 0)
        {
            w.WriteError($"ERR Can't execute '{def.Name}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context");
            return;
        }

        if (def.IsWrite && !client.IsPrimaryLink && _server.Persistence?.WriteBlockedError is { } misconf)
        {
            w.WriteError(misconf);
            return;
        }

        if (def.IsWrite && _server.Config.ReplicaOf is not null && _server.Config.ReplicaReadOnly && !client.IsPrimaryLink)
        {
            w.WriteError("READONLY You can't write against a read only replica.");
            return;
        }

        Call(client, def, args, now);
    }

    /// <summary>Runs an already-validated command: used directly by EXEC.</summary>
    public void Call(ClientSession client, CommandDef def, ReadOnlySpan<ReadOnlyMemory<byte>> args, long now)
    {
        var ctx = _ctx;
        ctx.Client = client;
        ctx.Command = def;
        var db = ctx.Db = Databases[client.DbIndex];
        // Replicas never expire keys themselves: the primary's DEL is the only way a key goes away, so
        // replica and primary cannot diverge because of clock skew or timing.
        db.Expiry = !_server.IsReplica ? ExpiryPolicy.Active
            : client.IsPrimaryLink ? ExpiryPolicy.Ignore
            : def.IsWrite ? ExpiryPolicy.Active : ExpiryPolicy.Passive;
        ctx.Now = now;
        ctx.Dirty = 0;
        ctx.PropagateOverride = null;
        ctx.Serving = false;
        client.LastCommand = def.Name;

        long start = Stopwatch.GetTimestamp();
        def.Handler(ctx, args);
        // Per-shard counters: a shared counter per command would bounce one cache line between every core.
        ref var stat = ref CommandStats[def.Id];
        stat.Microseconds += (long)Stopwatch.GetElapsedTime(start).TotalMicroseconds;
        stat.Calls++;
        CommandsProcessed++;
        if (ctx.Dirty > 0) _server.AddDirty(ctx.Dirty);

        if (ctx.Dirty > 0 && _server.Propagator is { } propagator)
        {
            if (ctx.PropagateOverride is { } list)
            {
                foreach (var p in list) propagator.Propagate(client.DbIndex, p);
            }
            else
            {
                propagator.Propagate(client.DbIndex, args);
            }
        }

        // Like Redis' handleClientsBlockedOnKeys after each command; inside MULTI/EXEC only once the
        // whole transaction ran, so a waiter never sees an intermediate state.
        if (Blocking.HasReady && !client.InExec) ServeBlocked(now);
    }

    /// <summary>Serves clients blocked on keys that changed (FIFO per key).</summary>
    public void ServeBlocked(long now) =>
        Blocking.ServeReady(b => TryServe(b, now), (db, key) => Databases[db].Get(key, now) is not null);

    /// <summary>
    /// Re-runs a blocked client's command in "serve" mode: it pops and replies if it can, or reports that
    /// it would still block (nothing written). Propagates the resulting pop like a normal write.
    /// </summary>
    private bool TryServe(BlockedClient b, long now)
    {
        var client = b.Client;
        var def = b.Command;
        var args = b.Args.AsSpan();
        var ctx = _ctx;
        lock (client.OutputLock)
        {
            ctx.Client = client;
            ctx.Command = def;
            var db = ctx.Db = Databases[b.Db];
            db.Expiry = ExpiryPolicy.Active;
            ctx.Now = now;
            ctx.Dirty = 0;
            ctx.PropagateOverride = null;
            ctx.Serving = true;
            ctx.WouldBlock = false;
            def.Handler(ctx, args);
            ctx.Serving = false;
            if (ctx.WouldBlock) return false;
        }

        ref var stat = ref CommandStats[def.Id];
        stat.Calls++;
        CommandsProcessed++;
        if (ctx.Dirty > 0)
        {
            _server.AddDirty(ctx.Dirty);
            if (_server.Propagator is { } propagator && ctx.PropagateOverride is { } list)
            {
                foreach (var p in list) propagator.Propagate(b.Db, p);
            }
        }

        _server.Unblocks.OnUnblocked();
        _server.Unblocks.Enqueue(b);
        return true;
    }

    /// <summary>Periodic housekeeping (serverCron): active expiry, incremental rehash, stats.</summary>
    public void Cron()
    {
        long now = _server.NowMs;
        _server.PubSub.FlushPending(); // safety net for publishes that happened outside a client batch
        // Redis' slow expire cycle may use 25% of each tick.
        var budget = TimeSpan.FromMilliseconds(Math.Max(1, 250.0 / _server.Config.Hz));
        foreach (var db in Databases)
        {
            if (db.ExpiringCount > 0 && !_server.IsReplica) db.ActiveExpireCycle(now, Random, budget / Databases.Length + TimeSpan.FromMilliseconds(1));
            db.Keys.RehashFor(TimeSpan.FromMilliseconds(1));
        }

        long ticks = Environment.TickCount64;
        long elapsed = ticks - _lastSampleTicks;
        if (elapsed >= 100)
        {
            _opsSamples[_opsSampleIndex++ % OpsSamples] = (CommandsProcessed - _lastSampleCommands) * 1000 / elapsed;
            _lastSampleCommands = CommandsProcessed;
            _lastSampleTicks = ticks;
        }

        if (Blocking.HasReady) ServeBlocked(now); // keys changed outside a client command
        if (Blocking.QueuedEntries > 0) Blocking.Purge();
        _server.Propagator?.FlushBatch(); // DELs from active expiry
        _server.Unblocks.Drain();
    }

    internal static string UnknownCommandMessage(ReadOnlySpan<ReadOnlyMemory<byte>> args)
    {
        var sb = new StringBuilder();
        sb.Append("ERR unknown command '").Append(Sanitize(args[0].Span)).Append("', with args beginning with: ");
        for (int i = 1; i < args.Length && sb.Length < 128; i++) sb.Append('\'').Append(Sanitize(args[i].Span)).Append("' ");
        return sb.ToString();
    }

    private static string Sanitize(ReadOnlySpan<byte> s)
    {
        var text = Encoding.UTF8.GetString(s.Length > 64 ? s[..64] : s);
        return text.Replace('\r', ' ').Replace('\n', ' ');
    }
}

public struct CommandStat
{
    public long Calls;
    public long Microseconds;
}
