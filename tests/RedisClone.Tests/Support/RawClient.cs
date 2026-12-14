using System.Buffers;
using System.Net.Sockets;
using System.Text;
using RedisClone.Protocol;

namespace RedisClone.Tests.Support;

/// <summary>A minimal raw-socket RESP client for protocol-level tests.</summary>
public sealed class RawClient : IDisposable
{
    private readonly Socket _socket;
    private byte[] _buffer = new byte[64 * 1024];
    private int _filled;

    public RawClient(int port)
    {
        _socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        _socket.Connect("127.0.0.1", port);
        _socket.ReceiveTimeout = 5000;
    }

    public void Send(string text) => Send(Encoding.UTF8.GetBytes(text));

    public void Send(byte[] data) => _socket.Send(data);

    public RespValue Command(params string[] args)
    {
        Send(CommandHarness.Encode(args));
        return Read();
    }

    public RespValue Read()
    {
        while (true)
        {
            var seq = new ReadOnlySequence<byte>(_buffer, 0, _filled);
            if (RespReader.TryRead(ref seq, out var value) == ParseStatus.Complete)
            {
                int consumed = _filled - (int)seq.Length;
                Buffer.BlockCopy(_buffer, consumed, _buffer, 0, _filled - consumed);
                _filled -= consumed;
                return value!;
            }

            if (_filled == _buffer.Length) Array.Resize(ref _buffer, _buffer.Length * 2);
            int n = _socket.Receive(_buffer, _filled, _buffer.Length - _filled, SocketFlags.None);
            if (n == 0) throw new IOException("connection closed");
            _filled += n;
        }
    }

    /// <summary>True if the server closed the connection (reads 0 bytes) within the timeout.</summary>
    public bool IsClosedByServer()
    {
        try
        {
            while (true)
            {
                int n = _socket.Receive(_buffer, _filled, _buffer.Length - _filled, SocketFlags.None);
                if (n == 0) return true;
                _filled += n;
            }
        }
        catch (SocketException)
        {
            return true;
        }
    }

    public void Dispose() => _socket.Dispose();
}
