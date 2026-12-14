using RedisClone.Buffers;
using RedisClone.Protocol;

namespace RedisClone.Server;

/// <summary>
/// Per-connection server-side state. The transport owns the socket; this owns everything the command
/// layer needs: selected DB, protocol version, reply buffer, transaction and subscription state.
/// </summary>
public sealed class ClientSession : IDisposable
{
    private static long s_nextId;

    public ClientSession(string address = "", string localAddress = "")
    {
        Id = Interlocked.Increment(ref s_nextId);
        Address = address;
        LocalAddress = localAddress;
        Output = new PooledBufferWriter();
        Writer = new RespWriter(Output);
        CreatedAtMs = Environment.TickCount64;
        LastInteractionMs = CreatedAtMs;
    }

    public long Id { get; }
    public string Address { get; }
    public string LocalAddress { get; }
    public string? Name { get; set; }
    public string? LibName { get; set; }
    public string? LibVersion { get; set; }
    public long CreatedAtMs { get; }
    public long LastInteractionMs { get; set; }
    public string LastCommand { get; set; } = "NULL";

    /// <summary>
    /// Reply buffer. Commands write here under <see cref="OutputLock"/>; the connection drains it to the
    /// socket. The lock is uncontended except when another client publishes to this one (pub/sub).
    /// </summary>
    public PooledBufferWriter Output { get; }

    public RespWriter Writer { get; }

    public object OutputLock { get; } = new();

    public int DbIndex { get; set; }

    public bool Authenticated { get; set; }

    /// <summary>Set by QUIT, CLIENT KILL or a fatal protocol error: close after flushing replies.</summary>
    public bool CloseRequested { get; set; }

    /// <summary>Set for the primary's link on a replica: replies are discarded, writes are allowed.</summary>
    public bool IsPrimaryLink { get; set; }

    /// <summary>Set once this connection became a replica stream (after SYNC/PSYNC).</summary>
    public bool IsReplica { get; set; }

    public BatchCompletion Completion { get; } = new();

    /// <summary>Installed by the transport: asks it to flush <see cref="Output"/> soon (used for pushes).</summary>
    public Action<ClientSession>? FlushRequested { get; set; }

    /// <summary>Installed by the transport: closes the connection (CLIENT KILL, output limit exceeded).</summary>
    public Action<ClientSession>? CloseConnection { get; set; }

    // ---- Transactions (MULTI/EXEC/WATCH) ----
    public TransactionState? Transaction { get; set; }

    // ---- Pub/sub ----
    public HashSet<string> Channels { get; } = new(StringComparer.Ordinal);
    public HashSet<string> Patterns { get; } = new(StringComparer.Ordinal);
    public int SubscriptionCount => Channels.Count + Patterns.Count;

    /// <summary>Called from any thread to push data (e.g. a published message) to this client.</summary>
    public void Push(Action<RespWriter> write)
    {
        lock (OutputLock)
        {
            write(Writer);
        }

        FlushRequested?.Invoke(this);
    }

    public void Dispose() => Output.Dispose();
}

/// <summary>State of a client between MULTI and EXEC.</summary>
public sealed class TransactionState
{
    /// <summary>Queued commands, with arguments copied (the network buffer is gone by EXEC time).</summary>
    public List<ReadOnlyMemory<byte>[]> Queued { get; } = [];

    /// <summary>A queued command was rejected (unknown, wrong arity): EXEC must fail with EXECABORT.</summary>
    public bool Aborted { get; set; }

    public bool InMulti { get; set; }

    /// <summary>A watched key was modified: EXEC must return a null array.</summary>
    public bool Dirty { get; set; }

    /// <summary>Keys watched by this client as (db, key).</summary>
    public List<(int Db, byte[] Key)> Watched { get; } = [];
}
