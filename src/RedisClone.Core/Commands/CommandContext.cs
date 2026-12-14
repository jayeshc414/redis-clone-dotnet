using RedisClone.Protocol;
using RedisClone.Server;
using RedisClone.Storage;

namespace RedisClone.Commands;

/// <summary>
/// Everything a command handler may touch. One instance per executor thread, re-pointed before every
/// command, so dispatch allocates nothing.
/// </summary>
public sealed class CommandContext
{
    public CommandContext(ServerState server, Shard shard)
    {
        Server = server;
        Shard = shard;
    }

    public ServerState Server { get; }

    public Shard Shard { get; }

    public ClientSession Client { get; internal set; } = null!;

    public CommandDef Command { get; internal set; } = null!;

    /// <summary>The client's selected database on this shard.</summary>
    public Database Db { get; internal set; } = null!;

    /// <summary>Wall-clock time cached at the start of the batch (Unix ms), like Redis' cached mstime.</summary>
    public long Now { get; internal set; }

    public RespWriter Writer => Client.Writer;

    public ServerConfig Config => Server.Config;

    /// <summary>Count of modifications made by the current command (Redis' server.dirty): drives AOF and replication.</summary>
    public long Dirty { get; set; }

    /// <summary>Replacement argument lists to propagate instead of the original command (e.g. SET EX → SET PXAT).</summary>
    public List<ReadOnlyMemory<byte>[]>? PropagateOverride { get; set; }

    public void Propagate(params ReadOnlyMemory<byte>[] args) => (PropagateOverride ??= []).Add(args);

    /// <summary>True while a blocked client's command is re-run because one of its keys changed.</summary>
    public bool Serving { get; internal set; }

    /// <summary>Set by a handler in serve mode when there is still nothing for it (the client keeps waiting).</summary>
    public bool WouldBlock { get; internal set; }

    /// <summary>
    /// Called by a blocking command that found nothing to pop. Inside MULTI/EXEC (and for the replication
    /// link) it replies null at once, as Redis does; when re-run in serve mode it keeps the client waiting;
    /// otherwise it parks the client until one of <paramref name="keys"/> changes or the timeout passes.
    /// </summary>
    public void Block(ReadOnlySpan<ReadOnlyMemory<byte>> args, ReadOnlySpan<ReadOnlyMemory<byte>> keys, long timeoutMs, BlockedNullReply nullReply)
    {
        if (Serving)
        {
            WouldBlock = true;
            return;
        }

        if (Client.InExec || Client.IsPrimaryLink)
        {
            WriteBlockedNull(Writer, nullReply);
            return;
        }

        var copy = new ReadOnlyMemory<byte>[args.Length];
        for (int i = 0; i < args.Length; i++) copy[i] = args[i].ToArray();
        var keyCopies = new byte[keys.Length][];
        for (int i = 0; i < keys.Length; i++) keyCopies[i] = keys[i].ToArray();
        var blocked = new BlockedClient(Client, Shard, Command, copy, keyCopies, timeoutMs, nullReply);
        Shard.Blocking.Add(blocked);
        Server.Unblocks.OnBlocked();
        Client.PendingBlock = blocked;
        Client.CurrentBlock = blocked;
    }

    public static void WriteBlockedNull(RespWriter w, BlockedNullReply kind)
    {
        if (kind == BlockedNullReply.Bulk) w.WriteNull();
        else w.WriteNullArray();
    }

    public Database GetDb(int index) => Shard.Databases[index];

    /// <summary>Records a modification of <paramref name="key"/>: bumps dirty (persistence) and signals WATCH.</summary>
    public void KeyModified(ReadOnlySpan<byte> key, int changes = 1)
    {
        Dirty += changes;
        Db.Touch(key);
    }

    /// <summary>Lookup for read commands: applies lazy expiry and maintains keyspace hit/miss stats.</summary>
    public RedisEntry? LookupRead(ReadOnlySpan<byte> key)
    {
        var e = Db.Get(key, Now);
        if (e is null) Shard.KeyspaceMisses++;
        else Shard.KeyspaceHits++;
        return e;
    }

    /// <summary>Lookup for write commands (no stats).</summary>
    public RedisEntry? LookupWrite(ReadOnlySpan<byte> key) => Db.Get(key, Now);

    /// <summary>Gets a collection for writing, creating an empty one if absent. Null (WRONGTYPE written) on mismatch.</summary>
    public T? GetOrCreate<T>(ReadOnlySpan<byte> key) where T : RedisObject, new()
    {
        var e = LookupWrite(key);
        if (e is null)
        {
            var created = new T();
            Db.Add(key.ToArray(), created);
            return created;
        }

        if (e.Value is T t) return t;
        Writer.WriteRaw(Errors.WrongType);
        return null;
    }

    /// <summary>Redis never stores empty collections: the key disappears with its last element.</summary>
    public void DeleteIfEmpty(ReadOnlySpan<byte> key, int count)
    {
        if (count == 0) Db.Remove(key, Now);
    }

    /// <summary>Looks up a key of an expected type; writes WRONGTYPE and returns false on mismatch.</summary>
    public bool TryLookup<T>(ReadOnlySpan<byte> key, bool forWrite, out RedisEntry? entry, out T? value) where T : RedisObject
    {
        entry = forWrite ? LookupWrite(key) : LookupRead(key);
        value = null;
        if (entry is null) return true;
        if (entry.Value is T t)
        {
            value = t;
            return true;
        }

        Writer.WriteRaw(Errors.WrongType);
        return false;
    }
}
