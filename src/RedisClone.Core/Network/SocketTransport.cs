using System.Buffers;
using System.IO.Pipelines;
using System.Net.Sockets;

namespace RedisClone.Network;

/// <summary>
/// Adapts a <see cref="Socket"/> to an <see cref="IDuplexPipe"/>, the way Kestrel's socket transport
/// does: a receive loop fills the input pipe straight from the kernel into pooled memory, and a send
/// loop drains the output pipe. Neither loop allocates per operation: <c>Socket.ReceiveAsync(Memory)</c>
/// and <c>SendAsync</c> reuse a cached SocketAsyncEventArgs internally.
/// </summary>
public sealed class SocketTransport : IDuplexPipe, IAsyncDisposable
{
    // Input must be able to hold one maximal frame (512 MB bulk) or a large value could never complete.
    // That is effectively Redis' client-query-buffer-limit (1 GB) and is documented as a known risk.
    private static readonly PipeOptions InputOptions = new(
        pauseWriterThreshold: 768L * 1024 * 1024,
        resumeWriterThreshold: 384L * 1024 * 1024,
        minimumSegmentSize: 16 * 1024,
        useSynchronizationContext: false);

    // Output backpressure: if a client stops reading, FlushAsync blocks once 1 MB is queued, which
    // stops this connection's read loop and with it further command execution for that client.
    private static readonly PipeOptions OutputOptions = new(
        pauseWriterThreshold: 1024 * 1024,
        resumeWriterThreshold: 512 * 1024,
        minimumSegmentSize: 16 * 1024,
        useSynchronizationContext: false);

    private readonly Socket _socket;
    private readonly Pipe _input = new(InputOptions);
    private readonly Pipe _output = new(OutputOptions);
    private Task? _receiving;
    private Task? _sending;

    public SocketTransport(Socket socket)
    {
        _socket = socket;
        _socket.NoDelay = true; // request/response protocol: Nagle would add up to 40 ms per reply
    }

    public PipeReader Input => _input.Reader;

    public PipeWriter Output => _output.Writer;

    public string RemoteAddress => _socket.RemoteEndPoint?.ToString() ?? "";

    public string LocalAddress => _socket.LocalEndPoint?.ToString() ?? "";

    public void Start()
    {
        _receiving = ReceiveLoopAsync();
        _sending = SendLoopAsync();
    }

    private async Task ReceiveLoopAsync()
    {
        Exception? error = null;
        try
        {
            while (true)
            {
                var memory = _input.Writer.GetMemory(4096);
                int n = await _socket.ReceiveAsync(memory, SocketFlags.None).ConfigureAwait(false);
                if (n == 0) break; // orderly shutdown by the peer
                _input.Writer.Advance(n);
                var flush = await _input.Writer.FlushAsync().ConfigureAwait(false);
                if (flush.IsCompleted || flush.IsCanceled) break;
            }
        }
        catch (SocketException) { }
        catch (ObjectDisposedException) { }
        catch (Exception ex)
        {
            error = ex;
        }
        finally
        {
            await _input.Writer.CompleteAsync(error).ConfigureAwait(false);
        }
    }

    private async Task SendLoopAsync()
    {
        try
        {
            while (true)
            {
                var result = await _output.Reader.ReadAsync().ConfigureAwait(false);
                var buffer = result.Buffer;
                if (!buffer.IsEmpty)
                {
                    if (buffer.IsSingleSegment)
                    {
                        await _socket.SendAsync(buffer.First, SocketFlags.None).ConfigureAwait(false);
                    }
                    else
                    {
                        foreach (var segment in buffer)
                        {
                            await _socket.SendAsync(segment, SocketFlags.None).ConfigureAwait(false);
                        }
                    }
                }

                _output.Reader.AdvanceTo(buffer.End);
                if (result.IsCompleted || result.IsCanceled) break;
            }
        }
        catch (SocketException) { }
        catch (ObjectDisposedException) { }
        finally
        {
            await _output.Reader.CompleteAsync().ConfigureAwait(false);
            try { _socket.Shutdown(SocketShutdown.Both); } catch (SocketException) { } catch (ObjectDisposedException) { }
            // Unblock a pending receive so the input side completes too.
            _input.Writer.CancelPendingFlush();
            _socket.Close();
        }
    }

    /// <summary>Aborts the connection immediately (CLIENT KILL, server shutdown).</summary>
    public void Abort()
    {
        try { _socket.Shutdown(SocketShutdown.Both); } catch (SocketException) { } catch (ObjectDisposedException) { }
        _socket.Close();
    }

    public async ValueTask DisposeAsync()
    {
        await _output.Writer.CompleteAsync().ConfigureAwait(false);
        await _input.Reader.CompleteAsync().ConfigureAwait(false);
        if (_sending is not null) await _sending.ConfigureAwait(false);
        Abort();
        if (_receiving is not null) await _receiving.ConfigureAwait(false);
    }
}
