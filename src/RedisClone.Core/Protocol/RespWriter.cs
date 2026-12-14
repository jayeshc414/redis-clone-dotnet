using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;
using RedisClone.Buffers;

namespace RedisClone.Protocol;

/// <summary>
/// Serialises replies. Command handlers always speak "RESP3 intent" (map, set, double, null, push) and
/// the writer downgrades to the RESP2 encoding when the client has not sent <c>HELLO 3</c>, so the
/// protocol version is handled in exactly one place.
/// </summary>
public sealed class RespWriter
{
    private static ReadOnlySpan<byte> Crlf => "\r\n"u8;

    // Pre-encoded hot replies: one memcpy instead of formatting.
    private static readonly byte[][] SmallIntegers = BuildSmallIntegers();

    public RespWriter(PooledBufferWriter output) => Output = output;

    public PooledBufferWriter Output { get; }

    /// <summary>2 or 3, switched by HELLO.</summary>
    public int Protocol { get; set; } = 2;

    public bool IsResp3 => Protocol >= 3;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void WriteRaw(ReadOnlySpan<byte> bytes) => Output.Write(bytes);

    public void WriteOk() => Output.Write("+OK\r\n"u8);
    public void WriteQueued() => Output.Write("+QUEUED\r\n"u8);

    public void WriteSimpleString(ReadOnlySpan<byte> value) => WriteLine((byte)'+', value);

    public void WriteSimpleString(string value) => WriteAsciiLine((byte)'+', value);

    /// <summary>Writes an error line. <paramref name="message"/> must include the code, e.g. "ERR syntax error".</summary>
    public void WriteError(string message) => WriteAsciiLine((byte)'-', message);

    public void WriteError(ReadOnlySpan<byte> message) => WriteLine((byte)'-', message);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void WriteInteger(long value)
    {
        if ((ulong)value < (ulong)SmallIntegers.Length)
        {
            Output.Write(SmallIntegers[value]);
            return;
        }

        WriteNumberLine((byte)':', value);
    }

    public void WriteBulkString(ReadOnlySpan<byte> value)
    {
        // "$" + up to 10 digits + CRLF + payload + CRLF in one reservation.
        var span = Output.GetSpan(value.Length + 16);
        span[0] = (byte)'$';
        value.Length.TryFormat(span[1..], out int digits, provider: CultureInfo.InvariantCulture);
        int pos = 1 + digits;
        span[pos++] = (byte)'\r';
        span[pos++] = (byte)'\n';
        value.CopyTo(span[pos..]);
        pos += value.Length;
        span[pos++] = (byte)'\r';
        span[pos++] = (byte)'\n';
        Output.Advance(pos);
    }

    public void WriteBulkString(string value)
    {
        int max = Encoding.UTF8.GetMaxByteCount(value.Length);
        if (max <= 512)
        {
            Span<byte> tmp = stackalloc byte[max];
            int n = Encoding.UTF8.GetBytes(value, tmp);
            WriteBulkString(tmp[..n]);
        }
        else
        {
            WriteBulkString(Encoding.UTF8.GetBytes(value));
        }
    }

    /// <summary>Integer rendered as a bulk string (e.g. INCRBYFLOAT, or HGET on an int-encoded value).</summary>
    public void WriteBulkString(long value)
    {
        Span<byte> tmp = stackalloc byte[20];
        value.TryFormat(tmp, out int n, provider: CultureInfo.InvariantCulture);
        WriteBulkString(tmp[..n]);
    }

    /// <summary>Missing value: "$-1" in RESP2, "_" in RESP3.</summary>
    public void WriteNull() => Output.Write(IsResp3 ? "_\r\n"u8 : "$-1\r\n"u8);

    /// <summary>Missing aggregate: "*-1" in RESP2, "_" in RESP3 (e.g. EXEC aborted by WATCH).</summary>
    public void WriteNullArray() => Output.Write(IsResp3 ? "_\r\n"u8 : "*-1\r\n"u8);

    public void WriteArrayHeader(int count) => WriteNumberLine((byte)'*', count);

    public void WriteEmptyArray() => Output.Write("*0\r\n"u8);

    /// <summary>A map of <paramref name="pairs"/> entries; RESP2 sees a flat array of 2*pairs elements.</summary>
    public void WriteMapHeader(int pairs)
    {
        if (IsResp3) WriteNumberLine((byte)'%', pairs);
        else WriteNumberLine((byte)'*', pairs * 2L);
    }

    public void WriteSetHeader(int count) => WriteNumberLine(IsResp3 ? (byte)'~' : (byte)'*', count);

    /// <summary>Out-of-band push (pub/sub messages). RESP2 has no push type and uses a plain array.</summary>
    public void WritePushHeader(int count) => WriteNumberLine(IsResp3 ? (byte)'>' : (byte)'*', count);

    public void WriteBoolean(bool value)
    {
        if (IsResp3) Output.Write(value ? "#t\r\n"u8 : "#f\r\n"u8);
        else WriteInteger(value ? 1 : 0);
    }

    /// <summary>A double: ",1.5" in RESP3, a bulk string in RESP2 (what ZSCORE has always returned).</summary>
    public void WriteDouble(double value)
    {
        Span<byte> tmp = stackalloc byte[32];
        int n = FormatDouble(value, tmp);
        if (IsResp3) WriteLine((byte)',', tmp[..n]);
        else WriteBulkString(tmp[..n]);
    }

    /// <summary>Formats like Redis: shortest round-trip form, "inf"/"-inf", lower-case exponent.</summary>
    public static int FormatDouble(double value, Span<byte> destination)
    {
        if (double.IsPositiveInfinity(value)) { "inf"u8.CopyTo(destination); return 3; }
        if (double.IsNegativeInfinity(value)) { "-inf"u8.CopyTo(destination); return 4; }
        if (double.IsNaN(value)) { "nan"u8.CopyTo(destination); return 3; }

        value.TryFormat(destination, out int n, "R", CultureInfo.InvariantCulture);
        for (int i = 0; i < n; i++)
        {
            if (destination[i] == (byte)'E') destination[i] = (byte)'e';
        }

        return n;
    }

    public void WriteVerbatimText(string text)
    {
        // RESP3 verbatim string "=<len>\r\ntxt:<payload>\r\n" (INFO uses it); RESP2 gets a bulk string.
        if (!IsResp3)
        {
            WriteBulkString(text);
            return;
        }

        var bytes = Encoding.UTF8.GetBytes(text);
        WriteNumberLine((byte)'=', bytes.Length + 4L);
        Output.Write("txt:"u8);
        Output.Write(bytes);
        Output.Write(Crlf);
    }

    private void WriteLine(byte prefix, ReadOnlySpan<byte> value)
    {
        var span = Output.GetSpan(value.Length + 3);
        span[0] = prefix;
        value.CopyTo(span[1..]);
        span[value.Length + 1] = (byte)'\r';
        span[value.Length + 2] = (byte)'\n';
        Output.Advance(value.Length + 3);
    }

    private void WriteAsciiLine(byte prefix, string value)
    {
        var span = Output.GetSpan(value.Length * 3 + 3);
        span[0] = prefix;
        int n = Encoding.UTF8.GetBytes(value, span[1..]);
        span[n + 1] = (byte)'\r';
        span[n + 2] = (byte)'\n';
        Output.Advance(n + 3);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void WriteNumberLine(byte prefix, long value)
    {
        var span = Output.GetSpan(24);
        span[0] = prefix;
        value.TryFormat(span[1..], out int n, provider: CultureInfo.InvariantCulture);
        span[n + 1] = (byte)'\r';
        span[n + 2] = (byte)'\n';
        Output.Advance(n + 3);
    }

    private static byte[][] BuildSmallIntegers()
    {
        var table = new byte[1024][];
        for (int i = 0; i < table.Length; i++) table[i] = Encoding.ASCII.GetBytes($":{i}\r\n");
        return table;
    }
}
