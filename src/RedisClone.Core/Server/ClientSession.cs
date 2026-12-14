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

    /// <summary>Port the replica listens on (REPLCONF listening-port), shown in INFO and ROLE.</summary>
    public int ReplicaListeningPort { get; set; }

    /// <summary>Queued-output cap in bytes before the client is dropped; 0 means the pub/sub default.</summary>
    public long OutputLimit { get; set; }

    /// <summary>True while EXEC runs this client's queued commands (WAIT then answers immediately).</summary>
    public bool InExec { get; set; }

    /// <summary>Set by WAIT: the connection awaits the replicas' acknowledgements before replying.</summary>
    public (long Offset, int Replicas, long TimeoutMs)? PendingWait { get; set; }

    /// <summary>Set when the last command blocked (BLPOP...): the connection waits for it before reading on.</summary>
    public BlockedClient? PendingBlock { get; set; }

    /// <summary>The last wait this client started; CLIENT LIST shows flags=b while it is still waiting.</summary>
    public BlockedClient? CurrentBlock { get; set; }

    public BatchCompletion Completion { get; } = new();

    /// <summary>Per-connection scratch state owned by the executor (sharded mode's per-shard proxies).</summary>
    public object? ExecutorState { get; set; }

    /// <summary>Installed by the transport: asks it to flush <see cref="Output"/> soon (used for pushes).</summary>
    public Action<ClientSession>? FlushRequested { get; set; }

    /// <summary>Installed by the transport: closes the connection (CLIENT KILL, output limit exceeded).</summary>
    public Action<ClientSession>? CloseConnection { get; set; }

    // ---- Transactions (MULTI/EXEC/WATCH) ----
    public TransactionState? Transaction { get; set; }

    // ---- Pub/sub ----
    public HashSet<byte[]> Channels { get; } = new(Storage.ByteArrayComparer.Instance);
    public HashSet<byte[]> Patterns { get; } = new(Storage.ByteArrayComparer.Instance);
    public int SubscriptionCount => Channels.Count + Patterns.Count;

    private readonly System.Collections.Concurrent.ConcurrentQueue<byte[]> _pushes = new();
    private long _pendingPushBytes;

    /// <summary>Bytes of pushes queued but not yet written (client-output-buffer-limit accounting).</summary>
    public long PendingPushBytes => Interlocked.Read(ref _pendingPushBytes);

    /// <summary>
    /// Queues a pre-serialised push frame (pub/sub message). Safe from any thread and takes no lock, so
    /// a publisher never blocks on, or deadlocks with, the subscriber's own command execution.
    /// </summary>
    /// <returns>True if the client was not already waiting for a flush: the caller must schedule one
    /// (via <see cref="RequestPushFlush"/>), typically once after the whole batch, like Redis'
    /// clients_pending_write list processed in beforeSleep.</returns>
    public bool EnqueuePush(byte[] frame)
    {
        _pushes.Enqueue(frame);
        Interlocked.Add(ref _pendingPushBytes, frame.Length);
        return Interlocked.Exchange(ref _pushFlushPending, 1) == 0;
    }

    private int _pushFlushPending;

    /// <summary>Clears the pending flag, then asks the connection to flush (so no wake-up is lost).</summary>
    public void RequestPushFlush()
    {
        Volatile.Write(ref _pushFlushPending, 0);
        FlushRequested?.Invoke(this);
    }

    /// <summary>Moves queued pushes into <paramref name="destination"/>; call with <see cref="OutputLock"/> held.</summary>
    public void DrainPushes(System.Buffers.IBufferWriter<byte> destination)
    {
        while (_pushes.TryDequeue(out var frame))
        {
            System.Buffers.BuffersExtensions.Write(destination, frame);
            Interlocked.Add(ref _pendingPushBytes, -frame.Length);
        }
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
