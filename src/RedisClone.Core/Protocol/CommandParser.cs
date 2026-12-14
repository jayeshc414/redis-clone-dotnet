using System.Buffers;

namespace RedisClone.Protocol;

/// <summary>
/// Parses client requests: RESP arrays of bulk strings ("*2\r\n$3\r\nGET\r\n$1\r\nk\r\n") and the
/// telnet-friendly inline form ("GET k\r\n"). Stateless; the incomplete tail of the buffer is simply
/// re-parsed when more bytes arrive.
/// </summary>
public static class CommandParser
{
    /// <summary>
    /// Tries to parse one command from <paramref name="buffer"/>. On success the command is appended to
    /// <paramref name="batch"/> (unless it was empty) and <paramref name="buffer"/> is sliced past it.
    /// On <see cref="ParseStatus.Incomplete"/> neither is touched.
    /// </summary>
    public static ParseStatus TryParse(ref ReadOnlySequence<byte> buffer, RequestBatch batch, out string? error)
    {
        error = null;
        if (buffer.IsEmpty) return ParseStatus.Incomplete;

        // Fast path: almost every read lands in one contiguous segment, and plain span indexing is
        // markedly cheaper than SequenceReader's segment bookkeeping.
        if (buffer.IsSingleSegment && buffer.FirstSpan[0] == (byte)'*')
        {
            var fast = ParseMultiBulkContiguous(buffer.First, batch, out int consumed, out error);
            if (fast == ParseStatus.Complete)
            {
                batch.EndCommand();
                buffer = buffer.Slice(consumed);
            }
            else
            {
                batch.AbortCommand();
            }

            return fast;
        }

        var reader = new SequenceReader<byte>(buffer);
        reader.TryPeek(out byte first);
        var status = first == (byte)'*'
            ? ParseMultiBulk(ref reader, batch, out error)
            : ParseInline(ref reader, batch, out error);

        if (status == ParseStatus.Complete)
        {
            batch.EndCommand();
            buffer = buffer.Slice(reader.Position);
        }
        else
        {
            batch.AbortCommand();
        }

        return status;
    }

    private static ParseStatus ParseMultiBulk(ref SequenceReader<byte> reader, RequestBatch batch, out string? error)
    {
        error = null;
        reader.Advance(1);
        var status = RespParsing.TryReadInteger(ref reader, out long count);
        if (status == ParseStatus.Incomplete) return status;
        if (status == ParseStatus.Error || count > RespLimits.MaxMultiBulkLength)
        {
            error = "Protocol error: invalid multibulk length";
            return ParseStatus.Error;
        }

        batch.BeginCommand(count <= 0 ? 0 : (int)count);
        for (long i = 0; i < count; i++)
        {
            if (!reader.TryRead(out byte prefix)) return ParseStatus.Incomplete;
            if (prefix != (byte)'$')
            {
                error = $"Protocol error: expected '$', got '{(char)prefix}'";
                return ParseStatus.Error;
            }

            status = RespParsing.TryReadInteger(ref reader, out long length);
            if (status == ParseStatus.Incomplete) return status;
            if (status == ParseStatus.Error || length < 0 || length > RespLimits.MaxBulkLength)
            {
                error = "Protocol error: invalid bulk length";
                return ParseStatus.Error;
            }

            // Check availability before touching the payload: a 100 MB value arriving in small reads
            // costs one header parse per read, not a copy per read.
            if (reader.Remaining < length + 2) return ParseStatus.Incomplete;

            var payload = reader.UnreadSequence.Slice(0, length);
            reader.Advance(length);
            if (RespParsing.TryReadCrlf(ref reader) != ParseStatus.Complete)
            {
                error = "Protocol error: invalid bulk length";
                return ParseStatus.Error;
            }

            batch.AddArg(Materialize(payload, batch));
        }

        return ParseStatus.Complete;
    }

    private static ParseStatus ParseMultiBulkContiguous(ReadOnlyMemory<byte> memory, RequestBatch batch, out int consumed, out string? error)
    {
        error = null;
        consumed = 0;
        var span = memory.Span;
        int pos = 1;
        var status = ReadHeader(span, ref pos, out long count);
        if (status == ParseStatus.Incomplete) return status;
        if (status == ParseStatus.Error || count > RespLimits.MaxMultiBulkLength)
        {
            error = "Protocol error: invalid multibulk length";
            return ParseStatus.Error;
        }

        batch.BeginCommand(count <= 0 ? 0 : (int)count);
        for (long i = 0; i < count; i++)
        {
            if (pos >= span.Length) return ParseStatus.Incomplete;
            if (span[pos] != (byte)'$')
            {
                error = $"Protocol error: expected '$', got '{(char)span[pos]}'";
                return ParseStatus.Error;
            }

            pos++;
            status = ReadHeader(span, ref pos, out long length);
            if (status == ParseStatus.Incomplete) return status;
            if (status == ParseStatus.Error || length < 0 || length > RespLimits.MaxBulkLength)
            {
                error = "Protocol error: invalid bulk length";
                return ParseStatus.Error;
            }

            if (span.Length - pos < length + 2) return ParseStatus.Incomplete;
            int end = pos + (int)length;
            if (span[end] != (byte)'\r' || span[end + 1] != (byte)'\n')
            {
                error = "Protocol error: invalid bulk length";
                return ParseStatus.Error;
            }

            batch.AddArg(memory.Slice(pos, (int)length));
            pos = end + 2;
        }

        consumed = pos;
        return ParseStatus.Complete;
    }

    /// <summary>Reads "&lt;digits&gt;\r\n" starting at <paramref name="pos"/>.</summary>
    private static ParseStatus ReadHeader(ReadOnlySpan<byte> span, ref int pos, out long value)
    {
        value = 0;
        var rest = span[pos..];
        int limit = Math.Min(rest.Length, RespParsing.MaxHeaderLength + 1);
        int cr = rest[..limit].IndexOf((byte)'\r');
        if (cr < 0) return rest.Length > RespParsing.MaxHeaderLength ? ParseStatus.Error : ParseStatus.Incomplete;
        if (cr + 1 >= rest.Length) return ParseStatus.Incomplete;
        if (rest[cr + 1] != (byte)'\n' || !RespParsing.TryParseInt64(rest[..cr], out value)) return ParseStatus.Error;
        pos += cr + 2;
        return ParseStatus.Complete;
    }

    private static ReadOnlyMemory<byte> Materialize(in ReadOnlySequence<byte> payload, RequestBatch batch)
    {
        if (payload.IsSingleSegment) return payload.First; // zero-copy: a view into the pipe buffer

        var copy = batch.Arena.Allocate(checked((int)payload.Length));
        payload.CopyTo(copy.Span);
        return copy;
    }

    private static ParseStatus ParseInline(ref SequenceReader<byte> reader, RequestBatch batch, out string? error)
    {
        error = null;
        if (!reader.TryReadTo(out ReadOnlySequence<byte> line, (byte)'\n', advancePastDelimiter: true))
        {
            if (reader.Remaining > RespLimits.MaxInlineLength)
            {
                error = "Protocol error: too big inline request";
                return ParseStatus.Error;
            }

            return ParseStatus.Incomplete;
        }

        if (line.Length > RespLimits.MaxInlineLength)
        {
            error = "Protocol error: too big inline request";
            return ParseStatus.Error;
        }

        // Inline requests are rare (telnet, health checks), so flattening to one span is fine.
        ReadOnlyMemory<byte> text;
        if (line.IsSingleSegment)
        {
            text = line.First;
        }
        else
        {
            var copy = batch.Arena.Allocate((int)line.Length);
            line.CopyTo(copy.Span);
            text = copy;
        }

        if (!text.IsEmpty && text.Span[^1] == (byte)'\r') text = text[..^1];

        batch.BeginCommand(4);
        if (!SplitInline(text, batch))
        {
            error = "Protocol error: unbalanced quotes in request";
            return ParseStatus.Error;
        }

        return ParseStatus.Complete;
    }

    /// <summary>
    /// Splits like Redis' sdssplitargs: whitespace separated, with "double quotes" (supporting
    /// \n \r \t \b \a \\ \" and \xHH) and 'single quotes' (supporting \').
    /// </summary>
    private static bool SplitInline(ReadOnlyMemory<byte> text, RequestBatch batch)
    {
        var s = text.Span;
        int i = 0;
        while (true)
        {
            while (i < s.Length && IsSpace(s[i])) i++;
            if (i == s.Length) return true;

            byte q = s[i];
            if (q != (byte)'"' && q != (byte)'\'')
            {
                int start = i;
                while (i < s.Length && !IsSpace(s[i])) i++;
                batch.AddArg(text[start..i]);
                continue;
            }

            // Quoted token: unescape into the arena (output is never longer than the input).
            i++;
            var mem = batch.Arena.Allocate(s.Length - i);
            var dst = mem.Span;
            int n = 0;
            bool closed = false;
            while (i < s.Length)
            {
                byte c = s[i];
                if (q == (byte)'"' && c == (byte)'\\' && i + 1 < s.Length)
                {
                    byte e = s[i + 1];
                    if (e == (byte)'x' && i + 3 < s.Length && IsHex(s[i + 2]) && IsHex(s[i + 3]))
                    {
                        dst[n++] = (byte)((HexValue(s[i + 2]) << 4) | HexValue(s[i + 3]));
                        i += 4;
                        continue;
                    }

                    dst[n++] = e switch
                    {
                        (byte)'n' => (byte)'\n',
                        (byte)'r' => (byte)'\r',
                        (byte)'t' => (byte)'\t',
                        (byte)'b' => (byte)'\b',
                        (byte)'a' => (byte)'\a',
                        _ => e,
                    };
                    i += 2;
                }
                else if (q == (byte)'\'' && c == (byte)'\\' && i + 1 < s.Length && s[i + 1] == (byte)'\'')
                {
                    dst[n++] = (byte)'\'';
                    i += 2;
                }
                else if (c == q)
                {
                    i++;
                    // A closing quote must be followed by a space or the end of the line.
                    if (i < s.Length && !IsSpace(s[i])) return false;
                    closed = true;
                    break;
                }
                else
                {
                    dst[n++] = c;
                    i++;
                }
            }

            if (!closed) return false;
            batch.AddArg(mem[..n]);
        }
    }

    private static bool IsSpace(byte b) => b is (byte)' ' or (byte)'\t' or (byte)'\r' or (byte)'\n' or (byte)'\v' or (byte)'\f';
    private static bool IsHex(byte b) => (uint)(b - '0') <= 9 || (uint)((b | 0x20) - 'a') <= 5;
    private static int HexValue(byte b) => (uint)(b - '0') <= 9 ? b - '0' : (b | 0x20) - 'a' + 10;
}
