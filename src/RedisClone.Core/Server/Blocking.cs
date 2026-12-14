using System.Collections.Concurrent;
using RedisClone.Commands;
using RedisClone.Storage;

namespace RedisClone.Server;

/// <summary>What a blocking command replies when it times out (or runs inside MULTI with nothing to pop).</summary>
public enum BlockedNullReply : byte
{
    /// <summary>Null array: BLPOP, BRPOP, BLMPOP, BZPOPMIN/MAX, BZMPOP, XREAD.</summary>
    Array,

    /// <summary>Null bulk string: BLMOVE, BRPOPLPUSH.</summary>
    Bulk,
}

/// <summary>
/// A client parked by a blocking command. The connection awaits <see cref="Completion"/>; the shard that
/// owns the keys serves it by re-running the command when one of <see cref="Keys"/> changes.
/// <para>
/// Serving (shard thread) and timing out or disconnecting (connection thread) race; a small state machine
/// decides who wins, so a client is never both served and given a timeout reply, and an element is never
/// popped for a client that has gone.
/// </para>
/// </summary>
public sealed class BlockedClient
{
    private const int Waiting = 0, Serving = 1, Done = 2, Abandoned = 3;
    private readonly TaskCompletionSource _tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _state;

    public BlockedClient(ClientSession client, Shard shard, CommandDef command, ReadOnlyMemory<byte>[] args, byte[][] keys, long timeoutMs, BlockedNullReply nullReply)
    {
        Client = client;
        Shard = shard;
        Command = command;
        Args = args;
        Keys = keys;
        Db = client.DbIndex;
        TimeoutMs = timeoutMs;
        NullReply = nullReply;
        Sequence = Interlocked.Increment(ref s_sequence);
    }

    private static long s_sequence;

    public ClientSession Client { get; }

    public Shard Shard { get; }

    public CommandDef Command { get; }

    /// <summary>A private copy of the command: the network buffer it came from is reused while the client waits.</summary>
    public ReadOnlyMemory<byte>[] Args { get; }

    public byte[][] Keys { get; }

    public int Db { get; }

    /// <summary>0 = wait forever.</summary>
    public long TimeoutMs { get; }

    public BlockedNullReply NullReply { get; }

    /// <summary>Arrival order, for FIFO between clients waiting on the same key.</summary>
    public long Sequence { get; }

    /// <summary>Completes once the client has been served (its reply is in its output buffer).</summary>
    public Task Completion => _tcs.Task;

    public bool IsWaiting => Volatile.Read(ref _state) == Waiting;

    internal bool TryBeginServe() => Interlocked.CompareExchange(ref _state, Serving, Waiting) == Waiting;

    /// <summary>The re-run found nothing to pop after all: keep waiting, same place in line.</summary>
    internal void CancelServe() => Volatile.Write(ref _state, Waiting);

    internal void MarkServed() => Volatile.Write(ref _state, Done);

    internal void Complete() => _tcs.TrySetResult();

    /// <summary>Timeout or disconnect. False when a shard is serving it right now: then await <see cref="Completion"/>.</summary>
    public bool TryAbandon() => Interlocked.CompareExchange(ref _state, Abandoned, Waiting) == Waiting;

    public bool IsAbandoned => Volatile.Read(ref _state) == Abandoned;

    /// <summary>
    /// CLIENT KILL: stop waiting at once, as Redis unblocks a killed client synchronously, so a push
    /// right after the kill is not popped for a connection that is going away. False if already served.
    /// </summary>
    public bool Kill()
    {
        if (!TryAbandon()) return false;
        Complete();
        return true;
    }
}

/// <summary>
/// Per-shard index of blocked clients: per database, key → FIFO queue of clients waiting on it, and the
/// set of keys that changed since the last serving pass (Redis' <c>ready_keys</c>). Only the shard's own
/// thread (or a thread holding every shard paused) touches it.
/// </summary>
public sealed class BlockingRegistry
{
    private readonly Dictionary<byte[], LinkedList<BlockedClient>>[] _waiting;
    private readonly Dictionary<byte[], LinkedList<BlockedClient>>.AlternateLookup<ReadOnlySpan<byte>>[] _lookup;
    private readonly List<(int Db, byte[] Key)> _ready = [];
    private readonly HashSet<(int, byte[])> _readySet = new(ReadyComparer.Instance);
    private int _queued;

    public BlockingRegistry(Database[] databases)
    {
        _waiting = new Dictionary<byte[], LinkedList<BlockedClient>>[databases.Length];
        _lookup = new Dictionary<byte[], LinkedList<BlockedClient>>.AlternateLookup<ReadOnlySpan<byte>>[databases.Length];
        for (int i = 0; i < databases.Length; i++)
        {
            _waiting[i] = new Dictionary<byte[], LinkedList<BlockedClient>>(ByteArrayComparer.Instance);
            _lookup[i] = _waiting[i].GetAlternateLookup<ReadOnlySpan<byte>>();
            databases[i].KeyReady = OnKeyChanged;
        }
    }

    /// <summary>Queue entries, including ones whose client already left (purged lazily).</summary>
    public int QueuedEntries => _queued;

    public bool HasReady => _ready.Count > 0;

    public void Add(BlockedClient client)
    {
        var map = _waiting[client.Db];
        foreach (var key in client.Keys)
        {
            if (!map.TryGetValue(key, out var queue)) map[key] = queue = new LinkedList<BlockedClient>();
            // The same key twice in one command (BLPOP k k 0) waits once.
            if (queue.Last?.Value != client)
            {
                queue.AddLast(client);
                _queued++;
            }
        }
    }

    /// <summary>Database hook: any modification of a key someone waits on makes it "ready".</summary>
    private void OnKeyChanged(Database db, ReadOnlySpan<byte> key)
    {
        if (_waiting[db.Index].Count == 0) return;
        if (!_lookup[db.Index].TryGetValue(key, out var stored, out var queue) || queue.Count == 0) return;
        if (_readySet.Add((db.Index, stored))) _ready.Add((db.Index, stored));
    }

    /// <summary>
    /// Serves clients waiting on ready keys, oldest first, by re-running their command. Serving can make
    /// more keys ready (BLMOVE pushes to its destination), so it loops until nothing is left.
    /// </summary>
    public void ServeReady(Func<BlockedClient, bool> serve, Func<int, byte[], bool> keyExists)
    {
        while (_ready.Count > 0)
        {
            var batch = _ready.ToArray();
            _ready.Clear();
            _readySet.Clear();
            foreach (var (db, key) in batch)
            {
                if (!_waiting[db].TryGetValue(key, out var queue)) continue;
                var node = queue.First;
                while (node is not null)
                {
                    var next = node.Next;
                    var waiter = node.Value;
                    if (!waiter.IsWaiting)
                    {
                        Unlink(db, key, queue, node);
                    }
                    else
                    {
                        // An emptied key (popped by the client before) or a deleted one has nothing for anyone.
                        if (!keyExists(db, key)) break;
                        if (waiter.TryBeginServe())
                        {
                            if (serve(waiter))
                            {
                                waiter.MarkServed();
                                Unlink(db, key, queue, node);
                            }
                            else
                            {
                                waiter.CancelServe();
                            }
                        }
                    }

                    node = next;
                }
            }
        }
    }

    private void Unlink(int db, byte[] key, LinkedList<BlockedClient> queue, LinkedListNode<BlockedClient> node)
    {
        queue.Remove(node);
        _queued--;
        if (queue.Count == 0) _waiting[db].Remove(key);
    }

    /// <summary>Drops entries of clients that timed out, disconnected or were served through another key.</summary>
    public void Purge()
    {
        for (int db = 0; db < _waiting.Length; db++)
        {
            if (_waiting[db].Count == 0) continue;
            List<byte[]>? empty = null;
            foreach (var (key, queue) in _waiting[db])
            {
                var node = queue.First;
                while (node is not null)
                {
                    var next = node.Next;
                    if (!node.Value.IsWaiting)
                    {
                        queue.Remove(node);
                        _queued--;
                    }

                    node = next;
                }

                if (queue.Count == 0) (empty ??= []).Add(key);
            }

            if (empty is not null)
            {
                foreach (var k in empty) _waiting[db].Remove(k);
            }
        }
    }

    /// <summary>Clients waiting on <paramref name="key"/> (tests and introspection).</summary>
    public int WaitingOn(int db, ReadOnlySpan<byte> key) =>
        _lookup[db].TryGetValue(key, out var q) ? q.Count(b => b.IsWaiting) : 0;

    private sealed class ReadyComparer : IEqualityComparer<(int, byte[])>
    {
        public static readonly ReadyComparer Instance = new();

        public bool Equals((int, byte[]) x, (int, byte[]) y) => x.Item1 == y.Item1 && ByteArrayComparer.Instance.Equals(x.Item2, y.Item2);

        public int GetHashCode((int, byte[]) obj) => HashCode.Combine(obj.Item1, ByteArrayComparer.Instance.GetHashCode(obj.Item2));
    }
}

/// <summary>Server-wide: unblocked clients whose replies may be released after the current turn's AOF write.</summary>
public sealed class UnblockQueue
{
    private readonly ConcurrentQueue<BlockedClient> _queue = new();
    private long _blocked;

    /// <summary>Clients currently blocked (INFO clients: blocked_clients).</summary>
    public long BlockedCount => Interlocked.Read(ref _blocked);

    public void OnBlocked() => Interlocked.Increment(ref _blocked);

    public void OnUnblocked() => Interlocked.Decrement(ref _blocked);

    public void Enqueue(BlockedClient client) => _queue.Enqueue(client);

    /// <summary>Releases the served clients: called after the propagator flushed this turn's writes.</summary>
    public void Drain()
    {
        while (_queue.TryDequeue(out var c)) c.Complete();
    }
}
