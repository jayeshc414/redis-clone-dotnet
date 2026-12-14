using System.Buffers;
using System.Globalization;
using System.IO.Pipelines;
using System.Net.Sockets;
using System.Text;
using RedisClone.Commands;
using RedisClone.Network;
using RedisClone.Protocol;
using RedisClone.Server;

namespace RedisClone.Replication;

/// <summary>
/// A replica's connection to its primary. Loop: connect → handshake (AUTH, PING, REPLCONF) → PSYNC →
/// full sync (load the snapshot) or partial (CONTINUE) → apply the stream until the link breaks →
/// retry after a second. The stream is executed through the normal executor as a client flagged
/// <see cref="ClientSession.IsPrimaryLink"/>: allowed to write on a read-only replica, replies discarded.
/// </summary>
public sealed class ReplicaLink
{
    /// <summary>
    /// Commands per hand-off to the executor. Larger than a client's batch cap: the link is one
    /// connection carrying every write of the primary, so per-batch overhead matters more than fairness.
    /// </summary>
    private const int MaxApplyBatch = 16 * 1024;

    private readonly ServerState _state;
    private readonly ReplicationManager _manager;
    private readonly int _generation;
    private readonly CancellationTokenSource _cts = new();
    private readonly SemaphoreSlim _sendGate = new(1, 1);
    private Task? _task;
    private long _appliedOffset;

    internal ReplicaLink(ServerState state, ReplicationManager manager, string host, int port, int generation)
    {
        _state = state;
        _manager = manager;
        Target = (host, port);
        _generation = generation;
        DownSinceMs = Environment.TickCount64;
    }

    public (string Host, int Port) Target { get; }

    public bool IsUp { get; private set; }

    public bool SyncInProgress { get; private set; }

    public long LastIoMs { get; private set; }

    public long DownSinceMs { get; private set; }

    public int FullSyncs { get; private set; }

    public int PartialSyncs { get; private set; }

    /// <summary>Completes after each successful (full or partial) sync; tests wait on it.</summary>
    public event Action? Synced;

    internal void Start() => _task = Task.Run(RunAsync);

    internal void Stop() => _cts.Cancel();

    private async Task RunAsync()
    {
        var ct = _cts.Token;
        int failures = 0;
        while (!ct.IsCancellationRequested && _manager.IsCurrent(_generation))
        {
            try
            {
                await ConnectAndReplicateAsync(ct).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
            {
                Console.Error.WriteLine($"replication link to {Target.Host}:{Target.Port} lost: {ex.Message}");
            }
            finally
            {
                // A link that was up dropped (primary restarted a connection, network blip): reconnect at
                // once so a partial resync catches up while the gap is still in the backlog. Back off only
                // when connecting keeps failing.
                failures = IsUp ? 0 : failures + 1;
                if (IsUp) DownSinceMs = Environment.TickCount64;
                IsUp = false;
                SyncInProgress = false;
            }

            if (failures == 0) continue;
            try { await Task.Delay(Math.Min(1000, 100 * failures), ct).ConfigureAwait(false); }
            catch (OperationCanceledException) { break; }
        }
    }

    private async Task ConnectAndReplicateAsync(CancellationToken ct)
    {
        using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
        using (var connectTimeout = CancellationTokenSource.CreateLinkedTokenSource(ct))
        {
            connectTimeout.CancelAfter(TimeSpan.FromSeconds(_state.Config.ReplTimeout));
            await socket.ConnectAsync(Target.Host, Target.Port, connectTimeout.Token).ConfigureAwait(false);
        }

        var transport = new SocketTransport(socket);
        transport.Start();
        await using var _ = transport.ConfigureAwait(false);
        using var abort = ct.Register(transport.Abort);
        var input = transport.Input;
        var output = transport.Output;

        // ---- handshake: each step is request → single-line reply ----
        if (_state.Config.MasterAuth is { } pass) Expect(await RequestAsync(output, input, ct, "AUTH", pass), "+OK");
        var pong = await RequestAsync(output, input, ct, "PING");
        if (pong.StartsWith('-')) throw new IOException($"primary refused PING: {pong}");
        Expect(await RequestAsync(output, input, ct, "REPLCONF", "listening-port", _state.Config.Port.ToString(CultureInfo.InvariantCulture)), "+OK");
        Expect(await RequestAsync(output, input, ct, "REPLCONF", "capa", "psync2"), "+OK");

        var (replId, offset, db) = _manager.PsyncPosition();
        bool haveHistory = offset > 0 || FullSyncs + PartialSyncs > 0;
        var reply = await RequestAsync(output, input, ct, "PSYNC", haveHistory ? replId : "?", haveHistory ? (offset + 1).ToString(CultureInfo.InvariantCulture) : "-1");

        if (reply.StartsWith("+FULLRESYNC ", StringComparison.Ordinal))
        {
            var parts = reply.Split(' ');
            string newId = parts[1];
            long newOffset = long.Parse(parts[2], CultureInfo.InvariantCulture);
            SyncInProgress = true;
            using var snapshot = await ReadSnapshotAsync(input, ct).ConfigureAwait(false);
            await _state.Executor.RunExclusiveAsync(() => _manager.LoadFullSync(_generation, snapshot, newId, newOffset)).ConfigureAwait(false);
            SyncInProgress = false;
            FullSyncs++;
            db = 0;
            _appliedOffset = newOffset;
        }
        else if (reply.StartsWith("+CONTINUE", StringComparison.Ordinal))
        {
            var id = reply.Length > "+CONTINUE ".Length ? reply["+CONTINUE ".Length..].Trim() : null;
            _manager.OnContinue(_generation, id);
            PartialSyncs++;
            _appliedOffset = offset;
        }
        else
        {
            throw new IOException($"unexpected PSYNC reply: {reply}");
        }

        IsUp = true;
        Synced?.Invoke();
        Console.WriteLine($"MASTER <-> REPLICA sync with {Target.Host}:{Target.Port} complete ({(FullSyncs > 0 && reply[1] == 'F' ? "full" : "partial")})");

        using var ackLoopCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var ackLoop = AckLoopAsync(output, ackLoopCts.Token);
        try
        {
            await ApplyStreamAsync(input, output, db, ct).ConfigureAwait(false);
        }
        finally
        {
            await ackLoopCts.CancelAsync().ConfigureAwait(false);
            try { await ackLoop.ConfigureAwait(false); } catch (OperationCanceledException) { }
        }
    }

    /// <summary>
    /// Parses the stream into batches and runs them through the executor. Bytes count toward the
    /// replication offset only once applied, so an ACK never claims more than we have executed.
    /// </summary>
    private async Task ApplyStreamAsync(PipeReader input, PipeWriter output, int db, CancellationToken ct)
    {
        var session = new ClientSession($"{Target.Host}:{Target.Port}") { Authenticated = true, IsPrimaryLink = true, DbIndex = db };
        using var batch = new RequestBatch();
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var replTimeout = TimeSpan.FromSeconds(_state.Config.ReplTimeout);
        try
        {
            while (true)
            {
                timeout.CancelAfter(replTimeout); // no data, not even the primary's PING: the link is dead
                ReadResult result;
                try
                {
                    result = await input.ReadAsync(timeout.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (!ct.IsCancellationRequested)
                {
                    throw new IOException($"no data from the primary for {replTimeout.TotalSeconds:0} s (repl-timeout)");
                }

                LastIoMs = Environment.TickCount64;
                var buffer = result.Buffer;
                var applied = buffer.Start;   // everything before this has been executed
                var batchStart = buffer.Start;
                batch.Reset();

                while (!buffer.IsEmpty)
                {
                    var before = buffer.Start;
                    var status = CommandParser.TryParse(ref buffer, batch, out var error);
                    if (status == ParseStatus.Incomplete) break;
                    if (status == ParseStatus.Error) throw new IOException($"protocol error in replication stream: {error}");

                    if (batch.Count > 0 && IsGetAck(batch[batch.Count - 1]))
                    {
                        // Answer with the offset of everything before GETACK, then count GETACK itself.
                        batch.RemoveLast();
                        await ApplyAsync(session, batch, result.Buffer.Slice(batchStart, before)).ConfigureAwait(false);
                        await SendAckAsync(output, ct).ConfigureAwait(false);
                        Applied(result.Buffer.Slice(before, buffer.Start), session.DbIndex);
                        batch.Reset();
                        batchStart = buffer.Start;
                    }
                    else if (batch.Count >= MaxApplyBatch)
                    {
                        await ApplyAsync(session, batch, result.Buffer.Slice(batchStart, buffer.Start)).ConfigureAwait(false);
                        batch.Reset();
                        batchStart = buffer.Start;
                    }
                }

                await ApplyAsync(session, batch, result.Buffer.Slice(batchStart, buffer.Start)).ConfigureAwait(false);
                applied = buffer.Start;
                input.AdvanceTo(applied, buffer.End);
                if (result.IsCompleted || result.IsCanceled) throw new IOException("primary closed the connection");
            }
        }
        finally
        {
            session.Dispose();
        }
    }

    private async ValueTask ApplyAsync(ClientSession session, RequestBatch batch, ReadOnlySequence<byte> raw)
    {
        if (!_manager.IsCurrent(_generation)) throw new OperationCanceledException("replication target changed");
        if (batch.Count > 0) await _state.Executor.ExecuteAsync(session, batch).ConfigureAwait(false);
        lock (session.OutputLock) session.Output.Reset(); // a replica never answers its primary
        Applied(raw, session.DbIndex);
    }

    private void Applied(ReadOnlySequence<byte> raw, int db)
    {
        if (raw.IsEmpty) return;
        Interlocked.Add(ref _appliedOffset, raw.Length);
        _manager.OnApplied(_generation, raw, db);
    }

    private static bool IsGetAck(ReadOnlySpan<ReadOnlyMemory<byte>> args) =>
        args.Length >= 2 && Args.Is(args[0], "REPLCONF"u8) && Args.Is(args[1], "GETACK"u8);

    /// <summary>Replicas report their offset every second (and on GETACK); WAIT counts on it.</summary>
    private async Task AckLoopAsync(PipeWriter output, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            await Task.Delay(1000, ct).ConfigureAwait(false);
            await SendAckAsync(output, ct).ConfigureAwait(false);
        }
    }

    private async ValueTask SendAckAsync(PipeWriter output, CancellationToken ct)
    {
        await _sendGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            output.Write(RespCommand.Encode("REPLCONF", "ACK", Interlocked.Read(ref _appliedOffset).ToString(CultureInfo.InvariantCulture)));
            await output.FlushAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _sendGate.Release();
        }
    }

    // ---------------------------------------------------------------- handshake helpers

    private static void Expect(string reply, string expected)
    {
        if (!reply.StartsWith(expected, StringComparison.Ordinal)) throw new IOException($"primary replied '{reply}', expected {expected}");
    }

    private async Task<string> RequestAsync(PipeWriter output, PipeReader input, CancellationToken ct, params string[] args)
    {
        output.Write(RespCommand.Encode(args));
        await output.FlushAsync(ct).ConfigureAwait(false);
        return await ReadLineAsync(input, ct).ConfigureAwait(false);
    }

    private static async Task<string> ReadLineAsync(PipeReader input, CancellationToken ct)
    {
        while (true)
        {
            var result = await input.ReadAsync(ct).ConfigureAwait(false);
            var reader = new SequenceReader<byte>(result.Buffer);
            if (reader.TryReadTo(out ReadOnlySequence<byte> line, "\r\n"u8))
            {
                var text = Encoding.UTF8.GetString(line);
                input.AdvanceTo(reader.Position);
                return text;
            }

            input.AdvanceTo(result.Buffer.Start, result.Buffer.End);
            if (result.IsCompleted) throw new IOException("primary closed the connection during the handshake");
        }
    }

    /// <summary>Reads "$&lt;len&gt;\r\n" followed by len bytes (no trailing CRLF), skipping keep-alive newlines.</summary>
    private static async Task<MemoryStream> ReadSnapshotAsync(PipeReader input, CancellationToken ct)
    {
        string header;
        do header = await ReadLineAsync(input, ct).ConfigureAwait(false);
        while (header.Length == 0);
        if (header[0] != '$' || !long.TryParse(header.AsSpan(1), NumberStyles.None, CultureInfo.InvariantCulture, out long length) || length > int.MaxValue)
        {
            throw new IOException($"bad snapshot header from primary: {header}");
        }

        var ms = new MemoryStream((int)length);
        while (ms.Length < length)
        {
            var result = await input.ReadAsync(ct).ConfigureAwait(false);
            var take = result.Buffer.Slice(0, Math.Min(result.Buffer.Length, length - ms.Length));
            foreach (var segment in take) ms.Write(segment.Span);
            input.AdvanceTo(take.End);
            if (result.IsCompleted && ms.Length < length) throw new IOException("primary closed the connection during the snapshot transfer");
        }

        ms.Position = 0;
        return ms;
    }
}
