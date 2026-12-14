using System.Buffers;
using System.Buffers.Text;
using System.Globalization;
using System.Text;
using RedisClone.Buffers;
using RedisClone.Commands;
using RedisClone.Persistence;
using RedisClone.Server;
using RedisClone.Storage;

namespace RedisClone.Replication;

/// <summary>
/// Primary/replica replication, modelled on Redis' PSYNC2 protocol.
/// <para><b>As a primary</b> it is an <see cref="ICommandPropagator"/>: every write a shard executes is
/// encoded as RESP into a pending buffer; at the end of each executor turn (the same point the AOF is
/// written) the bytes are appended to the backlog and queued to every online replica, which the
/// connection layer then writes out asynchronously. The executor never waits for a replica.</para>
/// <para><b>As a replica</b> a <see cref="ReplicaLink"/> connects to the primary, performs the handshake
/// and full or partial sync, and applies the stream through the normal executor as a privileged client.</para>
/// <para>Thread-safety: shards propagate from their own threads, connections read state for INFO, and
/// the link runs on the thread pool, so everything mutable is guarded by <see cref="_lock"/>.</para>
/// </summary>
public sealed class ReplicationManager : ICommandPropagator, IDisposable
{
    private static readonly byte[] PingFrame = RespCommand.Encode("PING");
    private static readonly byte[] GetAckFrame = RespCommand.Encode("REPLCONF", "GETACK", "*");
    private const string NoReplId = "0000000000000000000000000000000000000000";

    private readonly ServerState _state;
    private readonly object _lock = new();
    private readonly PooledBufferWriter _pending = new(16 * 1024, 4 * 1024 * 1024);
    private readonly List<ReplicaInfo> _replicas = [];
    private readonly List<Waiter> _waiters = [];
    private ReplicationBacklog? _backlog;
    private int _selectedDb = -1;
    private string _replId;
    private string _replId2 = NoReplId;
    private long _secondOffset = -1;
    private long _lastPingMs;
    private long _fullSyncs;
    private long _partialSyncsOk;
    private long _partialSyncsErr;

    // ---- replica role ----
    private ReplicaLink? _link;
    private int _generation;   // bumped whenever the link is replaced or dropped: stale links stop applying
    private int _linkDb;       // database selected in the primary's stream, kept across reconnects

    public ReplicationManager(ServerState state)
    {
        _state = state;
        _replId = NewReplId();
        state.Replication = this;
        state.ReplicationInfo = RenderInfo;
        state.CronHooks.Add(Cron);
    }

    private ServerConfig Config => _state.Config;

    public string ReplId
    {
        get { lock (_lock) return _replId; }
    }

    /// <summary>master_repl_offset: bytes of stream produced (primary) or applied (replica).</summary>
    public long Offset
    {
        get { lock (_lock) return _backlog?.Offset ?? 0; }
    }

    public int ConnectedReplicas
    {
        get { lock (_lock) return _replicas.Count(r => r.State == ReplicaState.Online); }
    }

    public ReplicaLink? Link => _link;

    /// <summary>Full syncs served, partial resyncs accepted and refused (INFO stats, as in Redis).</summary>
    public (long Full, long PartialOk, long PartialErr) SyncStats
    {
        get { lock (_lock) return (_fullSyncs, _partialSyncsOk, _partialSyncsErr); }
    }

    private static string NewReplId() => Convert.ToHexStringLower(System.Security.Cryptography.RandomNumberGenerator.GetBytes(20));

    // ======================================================================== primary: the stream

    public void Propagate(int db, ReadOnlySpan<ReadOnlyMemory<byte>> args)
    {
        lock (_lock)
        {
            if (db != _selectedDb)
            {
                Span<byte> num = stackalloc byte[11];
                Utf8Formatter.TryFormat(db, num, out int n);
                RespCommand.Write(_pending, ["SELECT"u8.ToArray(), num[..n].ToArray()]);
                _selectedDb = db;
            }

            RespCommand.Write(_pending, args);
        }
    }

    /// <summary>End of an executor turn: publish the turn's writes to the backlog and the replicas.</summary>
    public void FlushBatch()
    {
        List<ClientSession>? wake = null;
        lock (_lock)
        {
            if (_pending.WrittenCount == 0) return;
            var chunk = _pending.WrittenSpan.ToArray();
            _pending.Reset();
            FeedLocked(chunk, ref wake);
        }

        Wake(wake);
    }

    /// <summary>Appends raw stream bytes (not commands) such as PING or GETACK.</summary>
    private void FeedRaw(byte[] frame)
    {
        List<ClientSession>? wake = null;
        lock (_lock)
        {
            if (_pending.WrittenCount > 0)
            {
                // Keep stream order: whatever is pending was executed before this point.
                var chunk = _pending.WrittenSpan.ToArray();
                _pending.Reset();
                FeedLocked(chunk, ref wake);
            }

            FeedLocked(frame, ref wake);
        }

        Wake(wake);
    }

    private void FeedLocked(byte[] chunk, ref List<ClientSession>? wake)
    {
        _backlog!.Append(chunk);
        foreach (var r in _replicas)
        {
            if (r.State == ReplicaState.Online)
            {
                if (r.Session.EnqueuePush(chunk)) (wake ??= []).Add(r.Session);
            }
            else
            {
                // Full sync in progress: the snapshot must reach the replica first (Redis' replica output
                // buffer accumulates the stream during BGSAVE the same way).
                r.Buffered.Add(chunk);
            }
        }
    }

    private static void Wake(List<ClientSession>? sessions)
    {
        if (sessions is null) return;
        foreach (var s in sessions) s.RequestPushFlush();
    }

    private void EnsureBacklogLocked()
    {
        if (_backlog is not null) return;
        _backlog = new ReplicationBacklog(Config.ReplBacklogSize);
    }

    // ======================================================================== primary: sync

    /// <summary>
    /// PSYNC replid offset (or SYNC). Runs with every shard paused, so the capture, the reported offset
    /// and the point where the replica starts buffering the stream are one consistent cut.
    /// </summary>
    public void HandlePsync(CommandContext ctx, string replId, long psyncOffset, bool legacySync)
    {
        var w = ctx.Writer;
        var session = ctx.Client;
        if (_state.IsReplica)
        {
            // Chained replication would need the link to apply and feed atomically; out of scope.
            w.WriteError("ERR PSYNC is not supported on a replica (no chained replication)");
            return;
        }

        if (session.IsReplica)
        {
            w.WriteError("ERR this connection is already a replica");
            return;
        }

        bool install;
        ReplicaInfo replica;
        lock (_lock)
        {
            EnsureBacklogLocked();
            install = _state.ReplicationPropagator is null;
            if (_pending.WrittenCount > 0)
            {
                List<ClientSession>? wake = null;
                FeedLocked(_pending.WrittenSpan.ToArray(), ref wake);
                _pending.Reset();
                Wake(wake);
            }

            // The replica asks for the byte after the last one it has: psyncOffset - 1 bytes received.
            bool sameHistory = replId == _replId || (replId == _replId2 && psyncOffset <= _secondOffset);
            if (!legacySync && sameHistory && _backlog!.TryCopyFrom(psyncOffset - 1, out var missing))
            {
                w.WriteRaw(Encoding.ASCII.GetBytes($"+CONTINUE {_replId}\r\n"));
                replica = Attach(session, ReplicaState.Online);
                replica.AckOffset = psyncOffset - 1;
                if (missing.Length > 0) session.EnqueuePush(missing);
                _partialSyncsOk++;
                _selectedDb = -1; // the replica's selected db is unknown to us: re-establish it
            }
            else
            {
                if (!legacySync && replId != "?") _partialSyncsErr++;
                if (!legacySync) w.WriteRaw(Encoding.ASCII.GetBytes($"+FULLRESYNC {_replId} {_backlog!.Offset}\r\n"));
                replica = Attach(session, ReplicaState.WaitSnapshot);
                _selectedDb = -1; // the snapshot carries no "current db": the stream must SELECT first
                _fullSyncs++;
            }
        }

        if (install) _state.ReplicationPropagator = this;
        if (replica.State == ReplicaState.Online)
        {
            session.RequestPushFlush();
            return;
        }

        // Capture now (paused), serialise in the background like BGSAVE, then release snapshot + buffered stream.
        var capture = SnapshotCapture.Take(_state.Executor.Shards, Config.Databases, _state.NowMs);
        _ = Task.Run(() => CompleteFullSync(replica, capture));
    }

    private ReplicaInfo Attach(ClientSession session, ReplicaState state)
    {
        session.IsReplica = true;
        session.OutputLimit = Config.ReplicaOutputLimit;
        var r = new ReplicaInfo(session, state);
        _replicas.Add(r);
        return r;
    }

    private void CompleteFullSync(ReplicaInfo replica, SnapshotCapture capture)
    {
        byte[] frame;
        try
        {
            using var ms = new MemoryStream();
            SnapshotWriter.Write(ms, capture, _state.Version);
            // Bulk-string framing without the trailing CRLF, exactly like Redis' RDB transfer.
            var header = Encoding.ASCII.GetBytes($"${ms.Length}\r\n");
            frame = new byte[header.Length + ms.Length];
            header.CopyTo(frame, 0);
            ms.GetBuffer().AsSpan(0, (int)ms.Length).CopyTo(frame.AsSpan(header.Length));
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine($"replica {replica.Session.Address}: snapshot for full sync failed: {ex.Message}");
            replica.Session.CloseConnection?.Invoke(replica.Session);
            return;
        }

        lock (_lock)
        {
            if (!_replicas.Contains(replica)) return; // disconnected meanwhile
            // The snapshot itself must not count against the stream limit.
            replica.Session.OutputLimit = Config.ReplicaOutputLimit + frame.Length;
            replica.Session.EnqueuePush(frame);
            foreach (var chunk in replica.Buffered) replica.Session.EnqueuePush(chunk);
            replica.Buffered.Clear();
            replica.State = ReplicaState.Online;
            replica.AckOffset = 0;
        }

        replica.Session.RequestPushFlush();
        Console.WriteLine($"Synchronization with replica {replica.Session.Address} succeeded ({frame.Length} bytes)");
    }

    /// <summary>REPLCONF ACK offset from a replica.</summary>
    public void OnAck(ClientSession session, long offset)
    {
        List<Waiter>? done = null;
        lock (_lock)
        {
            foreach (var r in _replicas)
            {
                if (r.Session != session) continue;
                r.AckOffset = Math.Max(r.AckOffset, offset);
                r.LastAckMs = Environment.TickCount64;
            }

            for (int i = _waiters.Count - 1; i >= 0; i--)
            {
                var wt = _waiters[i];
                if (CountAckedLocked(wt.Offset) >= wt.Replicas)
                {
                    (done ??= []).Add(wt);
                    _waiters.RemoveAt(i);
                }
            }
        }

        if (done is null) return;
        foreach (var wt in done) wt.Completion.TrySetResult();
    }

    public void OnDisconnect(ClientSession session)
    {
        if (!session.IsReplica) return;
        lock (_lock) _replicas.RemoveAll(r => r.Session == session);
    }

    // ======================================================================== WAIT

    /// <summary>Called by the WAIT handler on the executor: the offset this client's writes reach.</summary>
    public long OffsetForWait()
    {
        FlushBatch(); // this turn's writes, including the caller's, become part of the stream now
        return Offset;
    }

    public int CountAcked(long offset)
    {
        lock (_lock) return CountAckedLocked(offset);
    }

    private int CountAckedLocked(long offset)
    {
        int n = 0;
        foreach (var r in _replicas)
        {
            if (r.State == ReplicaState.Online && r.AckOffset >= offset) n++;
        }

        return n;
    }

    /// <summary>
    /// WAIT numreplicas timeout: completes when enough replicas acknowledged <paramref name="offset"/> or
    /// the timeout passes (0 = forever). Runs on the connection, never blocking an executor thread.
    /// </summary>
    public async Task<int> WaitAsync(long offset, int replicas, long timeoutMs, CancellationToken cancellationToken)
    {
        Waiter waiter;
        lock (_lock)
        {
            if (CountAckedLocked(offset) >= replicas || _replicas.Count == 0) return CountAckedLocked(offset);
            waiter = new Waiter(offset, replicas);
            _waiters.Add(waiter);
        }

        // Ask for acknowledgements now instead of waiting for the replicas' 1 s ACK timer.
        FeedRaw(GetAckFrame);
        try
        {
            var task = waiter.Completion.Task;
            if (timeoutMs > 0) await task.WaitAsync(TimeSpan.FromMilliseconds(timeoutMs), cancellationToken).ConfigureAwait(false);
            else await task.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (TimeoutException) { }
        finally
        {
            lock (_lock) _waiters.Remove(waiter);
        }

        return CountAcked(offset);
    }

    // ======================================================================== role changes

    /// <summary>
    /// REPLICAOF host port (exclusive). A primary turning into a replica drops its own replicas (they
    /// will reconnect and resync) and keeps its replication id and offset, so the new primary can accept
    /// a partial resync if it has the same history (e.g. it is a promoted former replica of ours).
    /// </summary>
    public void BecomeReplicaOf(string host, int port)
    {
        List<ReplicaInfo> drop;
        lock (_lock)
        {
            _generation++;
            _link?.Stop();
            drop = [.. _replicas];
            _replicas.Clear();
            _state.ReplicationPropagator = null;
            if (_pending.WrittenCount > 0)
            {
                List<ClientSession>? ignored = null;
                EnsureBacklogLocked();
                FeedLocked(_pending.WrittenSpan.ToArray(), ref ignored);
                _pending.Reset();
            }

            _linkDb = _selectedDb < 0 ? 0 : _selectedDb;
            _link = new ReplicaLink(_state, this, host, port, _generation);
        }

        _state.Config.ReplicaOf = $"{host} {port}";
        foreach (var r in drop) r.Session.CloseConnection?.Invoke(r.Session);
        _link.Start();
    }

    /// <summary>
    /// REPLICAOF NO ONE (exclusive): promotion. The old replication id becomes replid2, valid up to the
    /// current offset, and a fresh id starts here. Other replicas of the old primary can then switch to
    /// us with a partial resync instead of a full one (PSYNC2).
    /// </summary>
    public void Promote()
    {
        ReplicaLink? link;
        lock (_lock)
        {
            if (_state.Config.ReplicaOf is null) return;
            _generation++;
            link = _link;
            _link = null;
            EnsureBacklogLocked();
            _replId2 = _replId;
            _secondOffset = _backlog!.Offset + 1;
            _replId = NewReplId();
            _selectedDb = -1;
        }

        link?.Stop();
        _state.Config.ReplicaOf = null;
        Console.WriteLine($"MASTER MODE enabled; new replication id {_replId}, old id {_replId2} valid up to offset {_secondOffset - 1}");
    }

    // ======================================================================== replica: called by the link

    internal (string ReplId, long Offset, int Db) PsyncPosition()
    {
        lock (_lock) return (_replId, Offset, _linkDb);
    }

    internal bool IsCurrent(int generation) => Volatile.Read(ref _generation) == generation;

    /// <summary>Replaces the dataset with the primary's snapshot. Runs with every shard paused.</summary>
    internal void LoadFullSync(int generation, Stream snapshot, string replId, long offset)
    {
        if (!IsCurrent(generation)) return;
        foreach (var shard in _state.Executor.Shards)
        {
            foreach (var db in shard.Databases) db.Clear();
        }

        var result = SnapshotReader.Load(snapshot, (db, key) => _state.Executor.ShardFor(key).Databases[db], _state.NowMs);
        lock (_lock)
        {
            _replId = replId;
            _replId2 = NoReplId;
            _secondOffset = -1;
            _backlog ??= new ReplicationBacklog(Config.ReplBacklogSize);
            _backlog.Reset(offset);
            _linkDb = 0;
        }

        _state.Persistence?.OnDatasetReplaced();
        Console.WriteLine($"MASTER <-> REPLICA sync: loaded {result.Keys} keys from the primary's snapshot, offset {offset}");
    }

    internal void OnContinue(int generation, string? newReplId)
    {
        lock (_lock)
        {
            if (!IsCurrent(generation)) return;
            EnsureBacklogLocked();
            if (newReplId is not null && newReplId != _replId)
            {
                // The primary was promoted since we last synced: its old id is ours, adopt the new one.
                _replId2 = _replId;
                _secondOffset = _backlog!.Offset + 1;
                _replId = newReplId;
            }
        }
    }

    /// <summary>Bytes of the primary's stream that the link has applied: they extend our own history.</summary>
    internal void OnApplied(int generation, ReadOnlySequence<byte> bytes, int db)
    {
        lock (_lock)
        {
            if (!IsCurrent(generation)) return;
            EnsureBacklogLocked();
            _backlog!.Append(bytes);
            _linkDb = db;
        }
    }

    // ======================================================================== cron, info, role

    private void Cron(long nowMs)
    {
        if (_state.IsReplica || _state.ReplicationPropagator is null) return;
        if (nowMs - _lastPingMs < Config.ReplPingReplicaPeriod * 1000L) return;
        _lastPingMs = nowMs;
        bool any;
        lock (_lock) any = _replicas.Count > 0;
        // Keeps the link alive and lets replicas detect a dead primary (repl-timeout).
        if (any) FeedRaw(PingFrame);
        lock (_lock) _backlog?.Resize(Config.ReplBacklogSize);
    }

    public string RenderInfo()
    {
        var sb = new StringBuilder("# Replication\r\n");
        void Line(string k, object v) => sb.Append(k).Append(':').Append(Convert.ToString(v, CultureInfo.InvariantCulture)).Append("\r\n");
        lock (_lock)
        {
            long offset = _backlog?.Offset ?? 0;
            if (_state.Config.ReplicaOf is not null && _link is { } link)
            {
                var (host, port) = link.Target;
                Line("role", "slave");
                Line("master_host", host);
                Line("master_port", port);
                Line("master_link_status", link.IsUp ? "up" : "down");
                Line("master_last_io_seconds_ago", link.LastIoMs == 0 ? -1 : (Environment.TickCount64 - link.LastIoMs) / 1000);
                Line("master_sync_in_progress", link.SyncInProgress ? 1 : 0);
                Line("slave_read_repl_offset", offset);
                Line("slave_repl_offset", offset);
                Line("slave_priority", 100);
                Line("slave_read_only", Config.ReplicaReadOnly ? 1 : 0);
                Line("replica_announced", 1);
                if (!link.IsUp) Line("master_link_down_since_seconds", link.DownSinceMs == 0 ? -1 : (Environment.TickCount64 - link.DownSinceMs) / 1000);
                Line("master_full_syncs", link.FullSyncs);
                Line("master_partial_syncs", link.PartialSyncs);
            }
            else
            {
                Line("role", "master");
            }

            Line("connected_slaves", _replicas.Count);
            for (int i = 0; i < _replicas.Count; i++)
            {
                var r = _replicas[i];
                var ip = HostOf(r.Session.Address);
                long lag = r.LastAckMs == 0 ? -1 : (Environment.TickCount64 - r.LastAckMs) / 1000;
                sb.Append(CultureInfo.InvariantCulture,
                    $"slave{i}:ip={ip},port={r.Session.ReplicaListeningPort},state={(r.State == ReplicaState.Online ? "online" : "wait_bgsave")},offset={r.AckOffset},lag={lag}\r\n");
            }

            Line("master_failover_state", "no-failover");
            Line("master_replid", _replId);
            Line("master_replid2", _replId2);
            Line("master_repl_offset", offset);
            Line("second_repl_offset", _secondOffset);
            Line("repl_backlog_active", _backlog is null ? 0 : 1);
            Line("repl_backlog_size", _backlog?.Size ?? Config.ReplBacklogSize);
            Line("repl_backlog_first_byte_offset", _backlog?.FirstByteOffset ?? 0);
            Line("repl_backlog_histlen", _backlog?.HistoryLength ?? 0);
        }

        return sb.Append("\r\n").ToString();
    }

    /// <summary>ROLE: ["master", offset, [[ip, port, offset]...]] or ["slave", host, port, state, offset].</summary>
    public void WriteRole(Protocol.RespWriter w)
    {
        lock (_lock)
        {
            long offset = _backlog?.Offset ?? 0;
            if (_state.Config.ReplicaOf is not null && _link is { } link)
            {
                var (host, port) = link.Target;
                w.WriteArrayHeader(5);
                w.WriteBulkString("slave"u8);
                w.WriteBulkString(host);
                w.WriteInteger(port);
                w.WriteBulkString(link.IsUp ? "connected" : link.SyncInProgress ? "sync" : "connecting");
                w.WriteInteger(offset);
                return;
            }

            w.WriteArrayHeader(3);
            w.WriteBulkString("master"u8);
            w.WriteInteger(offset);
            var online = _replicas.Where(r => r.State == ReplicaState.Online).ToList();
            w.WriteArrayHeader(online.Count);
            foreach (var r in online)
            {
                w.WriteArrayHeader(3);
                w.WriteBulkString(HostOf(r.Session.Address));
                w.WriteBulkString(r.Session.ReplicaListeningPort.ToString(CultureInfo.InvariantCulture));
                w.WriteBulkString(r.AckOffset.ToString(CultureInfo.InvariantCulture));
            }
        }
    }

    private static string HostOf(string endpoint)
    {
        int colon = endpoint.LastIndexOf(':');
        var host = colon > 0 ? endpoint[..colon] : endpoint;
        return host.Trim('[', ']').Replace("::ffff:", "", StringComparison.Ordinal);
    }

    public void Dispose()
    {
        ReplicaLink? link;
        lock (_lock)
        {
            _generation++;
            link = _link;
        }

        link?.Stop();
        _pending.Dispose();
    }

    private enum ReplicaState { WaitSnapshot, Online }

    private sealed class ReplicaInfo(ClientSession session, ReplicaState state)
    {
        public ClientSession Session { get; } = session;
        public ReplicaState State { get; set; } = state;
        public List<byte[]> Buffered { get; } = [];
        public long AckOffset { get; set; }
        public long LastAckMs { get; set; }
    }

    private sealed class Waiter(long offset, int replicas)
    {
        public long Offset { get; } = offset;
        public int Replicas { get; } = replicas;
        public TaskCompletionSource Completion { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }
}
