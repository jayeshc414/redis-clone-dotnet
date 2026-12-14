using System.Buffers;
using System.Buffers.Text;

namespace RedisClone.Replication;

/// <summary>Encodes a command as a RESP array of bulk strings (the form of the AOF and the replication stream).</summary>
public static class RespCommand
{
    public static void Write(IBufferWriter<byte> output, ReadOnlySpan<ReadOnlyMemory<byte>> args)
    {
        WriteHeader(output, (byte)'*', args.Length);
        foreach (var a in args)
        {
            WriteHeader(output, (byte)'$', a.Length);
            output.Write(a.Span);
            output.Write("\r\n"u8);
        }
    }

    public static byte[] Encode(params string[] args)
    {
        var w = new ArrayBufferWriter<byte>();
        var mem = new ReadOnlyMemory<byte>[args.Length];
        for (int i = 0; i < args.Length; i++) mem[i] = System.Text.Encoding.UTF8.GetBytes(args[i]);
        Write(w, mem);
        return w.WrittenSpan.ToArray();
    }

    private static void WriteHeader(IBufferWriter<byte> output, byte prefix, long n)
    {
        var span = output.GetSpan(24);
        span[0] = prefix;
        Utf8Formatter.TryFormat(n, span[1..], out int len);
        span[len + 1] = (byte)'\r';
        span[len + 2] = (byte)'\n';
        output.Advance(len + 3);
    }
}
