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
            while (!Session.CloseRequested)
            {
                var result = await input.ReadAsync(cancellationToken).ConfigureAwait(false);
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

                    // WAIT ends the batch: its reply comes after an asynchronous wait, and any command
                    // pipelined behind it must not run (or reply) before that.
                    if (_batch.Count > countBefore && IsWait(_batch[_batch.Count - 1]))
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

    private static bool IsWait(ReadOnlySpan<ReadOnlyMemory<byte>> args) =>
        args.Length == 3 && Commands.Args.Is(args[0], "WAIT"u8);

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
