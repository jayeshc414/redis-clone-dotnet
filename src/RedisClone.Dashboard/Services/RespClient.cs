using System.Buffers;
using System.Globalization;
using System.IO.Pipelines;
using System.Net.Sockets;
using System.Text;
using RedisClone.Protocol;

namespace RedisClone.Dashboard.Services;

/// <summary>The operations the dashboard needs from a Redis-compatible server.</summary>
public interface IRedisClient : IAsyncDisposable
{
    /// <summary>"host:port" this client talks to.</summary>
    string Endpoint { get; }

    /// <summary>False once the socket has failed; the connector then opens a new one.</summary>
    bool IsConnected { get; }

    /// <summary>Sends one command and returns its reply. Error replies are returned, not thrown.</summary>
    Task<RespValue> ExecuteAsync(IReadOnlyList<string> args, CancellationToken ct = default);

    /// <summary>Sends every command in one write, then reads the replies in order.</summary>
    Task<RespValue[]> PipelineAsync(IReadOnlyList<IReadOnlyList<string>> commands, CancellationToken ct = default);
}

public static class RedisClientExtensions
{
    public static Task<RespValue> ExecuteAsync(this IRedisClient client, params string[] args) => client.ExecuteAsync(args, CancellationToken.None);

    /// <summary>Runs a command and throws <see cref="RedisErrorException"/> when the server answers with an error.</summary>
    public static async Task<RespValue> CheckedAsync(this IRedisClient client, params string[] args)
    {
        var reply = await client.ExecuteAsync(args, CancellationToken.None);
        return reply.Type is RespPrefix.Error or RespPrefix.BlobError ? throw new RedisErrorException(reply.AsString() ?? "ERR") : reply;
    }
}

/// <summary>An error reply turned into an exception, for callers that treat it as a failure.</summary>
public sealed class RedisErrorException(string message) : Exception(message);

/// <summary>
/// A minimal RESP2 client: one TCP connection, requests serialised by a semaphore so that
/// replies are matched to requests in order. Replies are parsed by the server's own
/// <see cref="RespReader"/>, so the dashboard and the server share one protocol implementation.
/// </summary>
public sealed class RespClient : IRedisClient
{
    private readonly Socket _socket;
    private readonly NetworkStream _stream;
    private readonly PipeReader _reader;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private volatile bool _broken;

    private RespClient(string endpoint, Socket socket)
    {
        Endpoint = endpoint;
        _socket = socket;
        _stream = new NetworkStream(socket, ownsSocket: true);
        _reader = PipeReader.Create(_stream);
    }

    public string Endpoint { get; }

    public bool IsConnected => !_broken;

    /// <summary>Connects to "host:port" (port defaults to 6379) and optionally authenticates.</summary>
    public static async Task<RespClient> ConnectAsync(string endpoint, string? password = null, TimeSpan? timeout = null, CancellationToken ct = default)
    {
        var (host, port) = Endpoints.Parse(endpoint);
        var socket = new Socket(SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cts.CancelAfter(timeout ?? TimeSpan.FromSeconds(3));
        try
        {
            await socket.ConnectAsync(host, port, cts.Token);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            socket.Dispose();
            throw new TimeoutException($"Timed out connecting to {endpoint}");
        }
        catch
        {
            socket.Dispose();
            throw;
        }

        var client = new RespClient(Endpoints.Format(host, port), socket);
        if (!string.IsNullOrEmpty(password))
        {
            var reply = await client.ExecuteAsync(["AUTH", password], ct);
            if (reply.Type == RespPrefix.Error)
            {
                await client.DisposeAsync();
                throw new RedisErrorException(reply.AsString() ?? "AUTH failed");
            }
        }

        return client;
    }

    public async Task<RespValue> ExecuteAsync(IReadOnlyList<string> args, CancellationToken ct = default)
    {
        var replies = await PipelineAsync([args], ct);
        return replies[0];
    }

    public async Task<RespValue[]> PipelineAsync(IReadOnlyList<IReadOnlyList<string>> commands, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_broken) throw new IOException($"Connection to {Endpoint} is closed");
        await _gate.WaitAsync(ct);
        try
        {
            var buffer = new ArrayBufferWriter<byte>(256);
            foreach (var cmd in commands) Encode(buffer, cmd);
            await _stream.WriteAsync(buffer.WrittenMemory, ct);

            var replies = new RespValue[commands.Count];
            for (int i = 0; i < replies.Length; i++) replies[i] = await ReadOneAsync(ct);
            return replies;
        }
        catch
        {
            // A half-read reply leaves the stream out of step with the requests: never reuse it.
            _broken = true;
            throw;
        }
        finally
        {
            _gate.Release();
        }
    }

    private async Task<RespValue> ReadOneAsync(CancellationToken ct)
    {
        while (true)
        {
            var result = await _reader.ReadAsync(ct);
            var buffer = result.Buffer;
            var status = RespReader.TryRead(ref buffer, out var value);
            if (status == ParseStatus.Complete)
            {
                _reader.AdvanceTo(buffer.Start);
                return value!;
            }

            if (status == ParseStatus.Error) throw new InvalidDataException($"Malformed reply from {Endpoint}");
            _reader.AdvanceTo(result.Buffer.Start, result.Buffer.End);
            if (result.IsCompleted) throw new IOException($"{Endpoint} closed the connection");
        }
    }

    /// <summary>Writes a command as a RESP array of bulk strings.</summary>
    internal static void Encode(IBufferWriter<byte> w, IReadOnlyList<string> args)
    {
        WriteHeader(w, '*', args.Count);
        foreach (var arg in args)
        {
            int len = Encoding.UTF8.GetByteCount(arg);
            WriteHeader(w, '$', len);
            var span = w.GetSpan(len + 2);
            Encoding.UTF8.GetBytes(arg, span);
            span[len] = (byte)'\r';
            span[len + 1] = (byte)'\n';
            w.Advance(len + 2);
        }
    }

    private static void WriteHeader(IBufferWriter<byte> w, char prefix, int n)
    {
        var text = string.Create(CultureInfo.InvariantCulture, $"{prefix}{n}\r\n");
        var span = w.GetSpan(text.Length);
        int written = Encoding.ASCII.GetBytes(text, span);
        w.Advance(written);
    }

    private bool _disposed;

    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;
        _broken = true;
        await _reader.CompleteAsync();
        await _stream.DisposeAsync();
        _gate.Dispose();
    }
}

/// <summary>Parsing and formatting of "host:port" endpoints.</summary>
public static class Endpoints
{
    public const int DefaultPort = 6379;

    public static (string Host, int Port) Parse(string endpoint)
    {
        var text = endpoint.Trim();
        if (text.Length == 0) throw new FormatException("Empty server address");
        int colon = text.LastIndexOf(':');
        // A bare IPv6 address has several colons and no port; "[::1]:6379" has brackets.
        if (colon < 0 || (text.IndexOf(':') != colon && !text.StartsWith('[')))
            return (text.Trim('[', ']'), DefaultPort);
        var host = text[..colon].Trim('[', ']');
        if (!int.TryParse(text.AsSpan(colon + 1), NumberStyles.None, CultureInfo.InvariantCulture, out int port) || port is < 1 or > 65535)
            throw new FormatException($"Invalid port in '{endpoint}'");
        return (host.Length == 0 ? "localhost" : host, port);
    }

    public static string Format(string host, int port) =>
        host.Contains(':') ? $"[{host}]:{port.ToString(CultureInfo.InvariantCulture)}" : $"{host}:{port.ToString(CultureInfo.InvariantCulture)}";

    public static bool TryNormalize(string endpoint, out string normalized)
    {
        try
        {
            var (h, p) = Parse(endpoint);
            normalized = Format(h, p);
            return true;
        }
        catch (FormatException)
        {
            normalized = "";
            return false;
        }
    }
}
