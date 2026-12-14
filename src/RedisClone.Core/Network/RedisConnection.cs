using System.Buffers;
using System.IO.Pipelines;
using RedisClone.Protocol;
using RedisClone.Server;

namespace RedisClone.Network;

/// <summary>
/// The per-connection loop: read → parse a batch → hand it to the executor → flush replies → release
/// the input buffer. Works over any <see cref="IDuplexPipe"/>, so tests can drive it with in-memory pipes.
/// </summary>
public sealed class RedisConnection
{
    /// <summary>Cap on commands per hand-off so one pipelining client cannot monopolise the executor.</summary>
    public const int MaxCommandsPerBatch = 1024;

    private readonly IDuplexPipe _transport;
    private readonly ServerState _server;
    private readonly SemaphoreSlim _writeGate = new(1, 1);
    private readonly RequestBatch _batch = new();
    private int _flushScheduled;

    public RedisConnection(IDuplexPipe transport, ClientSession session, ServerState server)
    {
        _transport = transport;
        _server = server;
        Session = session;
        session.FlushRequested = ScheduleFlush;
    }

    public ClientSession Session { get; }

    public async Task RunAsync(CancellationToken cancellationToken)
    {
        var input = _transport.Input;
        try
        {
            ValueTask<ReadResult>? pendingRead = null;
            while (!Session.CloseRequested)
            {
                var result = pendingRead is { } pr ? await pr.ConfigureAwait(false) : await input.ReadAsync(cancellationToken).ConfigureAwait(false);
                pendingRead = null;
                var buffer = result.Buffer;
                _batch.Reset();

                string? protocolError = null;
                bool batchFull = false;
                while (!buffer.IsEmpty)
                {
                    if (_batch.Count >= MaxCommandsPerBatch)
                    {
                        batchFull = true;
                        break;
                    }

                    int countBefore = _batch.Count;
                    var status = CommandParser.TryParse(ref buffer, _batch, out var error);
                    if (status == ParseStatus.Incomplete) break;
                    if (status == ParseStatus.Error)
                    {
                        protocolError = error;
                        break;
                    }

                    // WAIT and blocking commands end the batch: their reply may come after an asynchronous
                    // wait, and any command pipelined behind them must not run (or reply) before that.
                    if (_batch.Count > countBefore && EndsBatch(_batch[_batch.Count - 1]))
                    {
                        batchFull = true;
                        break;
                    }
                }

                if (_batch.Count > 0)
                {
                    Session.LastInteractionMs = Environment.TickCount64;
                    // Arguments point into `buffer`: it must not be released until execution finishes.
                    await _server.Executor.ExecuteAsync(Session, _batch).ConfigureAwait(false);
                }

                if (Session.PendingWait is { } wait && _server.Replication is { } replication)
                {
                    Session.PendingWait = null;
                    await FlushAsync().ConfigureAwait(false);
                    int acked = await replication.WaitAsync(wait.Offset, wait.Replicas, wait.TimeoutMs, cancellationToken).ConfigureAwait(false);
                    lock (Session.OutputLock) Session.Writer.WriteInteger(acked);
                }

                if (protocolError is not null)
                {
                    lock (Session.OutputLock) Session.Writer.WriteError(protocolError);
                    Session.CloseRequested = true;
                }

                await FlushAsync().ConfigureAwait(false);

                // Consumed up to what we parsed. If we stopped only because the batch was full, the rest
                // is not "examined": the next ReadAsync must return immediately instead of waiting for
                // new bytes.
                input.AdvanceTo(buffer.Start, batchFull ? buffer.Start : buffer.End);

                if (Session.PendingBlock is { } blocked)
                {
                    Session.PendingBlock = null;
                    bool gone = result.IsCompleted || result.IsCanceled;
                    pendingRead = await WaitBlockedAsync(blocked, input, gone, cancellationToken).ConfigureAwait(false);
                    await FlushAsync().ConfigureAwait(false);
                    if (gone || pendingRead is null) break;
                    continue;
                }

                if (result.IsCompleted || result.IsCanceled) break;
            }
        }
        catch (OperationCanceledException) { }
        catch (InvalidOperationException) { } // pipe completed under us during shutdown
        finally
        {
            _batch.Dispose();
            try { await FlushAsync().ConfigureAwait(false); } catch (InvalidOperationException) { } catch (OperationCanceledException) { }
        }
    }

    /// <summary>Copies pending replies into the transport and flushes. Serialised by an async gate.</summary>
    public async ValueTask FlushAsync()
    {
        await _writeGate.WaitAsync().ConfigureAwait(false);
        try
        {
            var output = _transport.Output;
            lock (Session.OutputLock)
            {
                // Replies first, then pushes: a SUBSCRIBE confirmation always precedes its messages.
                if (Session.Output.WrittenCount == 0 && Session.PendingPushBytes == 0) return;
                output.Write(Session.Output.WrittenSpan);
                Session.Output.Reset();
                Session.DrainPushes(output);
            }

            await output.FlushAsync().ConfigureAwait(false);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    private static bool EndsBatch(ReadOnlySpan<ReadOnlyMemory<byte>> args)
    {
        var name = args[0].Span;
        if (name.Length < 4) return false;
        return (name[0] | 0x20) switch
        {
            (byte)'w' => args.Length == 3 && Commands.Args.Is(args[0], "WAIT"u8),
            (byte)'b' => Commands.Args.Is(args[0], "BLPOP"u8) || Commands.Args.Is(args[0], "BRPOP"u8) || Commands.Args.Is(args[0], "BLMOVE"u8)
                || Commands.Args.Is(args[0], "BRPOPLPUSH"u8) || Commands.Args.Is(args[0], "BLMPOP"u8) || Commands.Args.Is(args[0], "BZPOPMIN"u8)
                || Commands.Args.Is(args[0], "BZPOPMAX"u8) || Commands.Args.Is(args[0], "BZMPOP"u8),
            (byte)'x' => Commands.Args.Is(args[0], "XREAD"u8) || Commands.Args.Is(args[0], "XREADGROUP"u8),
            _ => false,
        };
    }

    /// <summary>
    /// Waits for a blocked command to be served, time out, or for the client to go away. Meanwhile the
    /// socket keeps being read, only to notice a disconnect (Redis sees it in its event loop): a client
    /// that left must not have an element popped for it. Returns the read still in flight (its data is
    /// the next pipelined commands), or null when the client disconnected.
    /// </summary>
    private async Task<ValueTask<ReadResult>?> WaitBlockedAsync(BlockedClient blocked, PipeReader input, bool gone, CancellationToken cancellationToken)
    {
        await FlushAsync().ConfigureAwait(false); // replies of commands before the blocking one
        if (gone)
        {
            if (blocked.TryAbandon()) _server.Unblocks.OnUnblocked();
            else await blocked.Completion.ConfigureAwait(false);
            return null;
        }

        using var timeout = new CancellationTokenSource();
        var delay = blocked.TimeoutMs > 0 ? Task.Delay(TimeSpan.FromMilliseconds(blocked.TimeoutMs), timeout.Token) : null;
        Task<ReadResult>? read = gone ? null : input.ReadAsync(cancellationToken).AsTask();
        bool disconnected = gone;
        try
        {
            while (true)
            {
                if (blocked.Completion.IsCompleted) break;
                var tasks = new List<Task>(3) { blocked.Completion };
                if (delay is not null) tasks.Add(delay);
                if (read is not null && !disconnected) tasks.Add(read);
                var done = await Task.WhenAny(tasks).ConfigureAwait(false);
                if (done == blocked.Completion) break;

                if (done == delay)
                {
                    if (blocked.TryAbandon())
                    {
                        _server.Unblocks.OnUnblocked();
                        lock (Session.OutputLock) Commands.CommandContext.WriteBlockedNull(Session.Writer, blocked.NullReply);
                        break;
                    }

                    await blocked.Completion.ConfigureAwait(false); // a shard is serving it right now
                    break;
                }

                // The read finished: either the client pipelined more commands (keep them for later and
                // stop watching), or it disconnected.
                if (read is { IsCompletedSuccessfully: true } r && !r.Result.IsCompleted && !r.Result.IsCanceled && !r.Result.Buffer.IsEmpty)
                {
                    tasks.Clear();
                    var rest = delay is null ? blocked.Completion : await Task.WhenAny(blocked.Completion, delay).ConfigureAwait(false);
                    if (rest == delay && blocked.TryAbandon())
                    {
                        _server.Unblocks.OnUnblocked();
                        lock (Session.OutputLock) Commands.CommandContext.WriteBlockedNull(Session.Writer, blocked.NullReply);
                    }
                    else
                    {
                        await blocked.Completion.ConfigureAwait(false);
                    }

                    return new ValueTask<ReadResult>(read);
                }

                disconnected = true;
                if (blocked.TryAbandon())
                {
                    _server.Unblocks.OnUnblocked();
                    break;
                }

                await blocked.Completion.ConfigureAwait(false);
                break;
            }
        }
        finally
        {
            timeout.Cancel();
        }

        if (disconnected || read is null) return null;
        return new ValueTask<ReadResult>(read);
    }

    /// <summary>Called (from any thread) after a push was written to this client's buffer.</summary>
    private void ScheduleFlush(ClientSession session)
    {
        long limit = session.OutputLimit > 0 ? session.OutputLimit : _server.Config.PubSubOutputLimit;
        if (session.PendingPushBytes > limit)
        {
            // A subscriber or replica that cannot keep up would otherwise grow without bound
            // (client-output-buffer-limit). A dropped replica reconnects and resyncs.
            session.CloseRequested = true;
            session.CloseConnection?.Invoke(session);
            return;
        }

        if (Interlocked.CompareExchange(ref _flushScheduled, 1, 0) != 0) return;
        ThreadPool.UnsafeQueueUserWorkItem(static async state =>
        {
            var self = (RedisConnection)state!;
            Volatile.Write(ref self._flushScheduled, 0);
            try
            {
                await self.FlushAsync().ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Connection is going away; the read loop handles cleanup.
            }
        }, this);
    }
}
