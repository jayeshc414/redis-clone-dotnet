using System.Buffers;
using System.Runtime.CompilerServices;

namespace RedisClone.Protocol;

/// <summary>Low-level helpers shared by the request parser and the general frame reader.</summary>
internal static class RespParsing
{
    /// <summary>Longest header line we accept, e.g. "$536870912" or ":-9223372036854775808".</summary>
    internal const int MaxHeaderLength = 32;

    /// <summary>
    /// Reads a signed decimal terminated by CRLF. On <see cref="ParseStatus.Incomplete"/> the reader
    /// position is unspecified; callers rewind by restarting from a saved copy of the reader.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static ParseStatus TryReadInteger(ref SequenceReader<byte> reader, out long value)
    {
        // Fast path: the whole line (digits + CR + LF) sits in the current span.
        var span = reader.UnreadSpan;
        int cr = span.Length > MaxHeaderLength ? span[..MaxHeaderLength].IndexOf((byte)'\r') : span.IndexOf((byte)'\r');
        if (cr >= 0 && cr + 1 < span.Length)
        {
            if (span[cr + 1] != (byte)'\n' || !TryParseInt64(span[..cr], out value))
            {
                value = 0;
                return ParseStatus.Error;
            }

            reader.Advance(cr + 2);
            return ParseStatus.Complete;
        }

        return TryReadIntegerSlow(ref reader, out value);
    }

    private static ParseStatus TryReadIntegerSlow(ref SequenceReader<byte> reader, out long value)
    {
        // The line straddles a segment boundary (or is incomplete). Copy at most 32 bytes to the stack.
        Span<byte> digits = stackalloc byte[MaxHeaderLength];
        int n = 0;
        value = 0;
        while (true)
        {
            if (!reader.TryRead(out byte b)) return ParseStatus.Incomplete;
            if (b == (byte)'\r')
            {
                if (!reader.TryRead(out byte lf)) return ParseStatus.Incomplete;
                if (lf != (byte)'\n') return ParseStatus.Error;
                return TryParseInt64(digits[..n], out value) ? ParseStatus.Complete : ParseStatus.Error;
            }

            if (n == MaxHeaderLength) return ParseStatus.Error;
            digits[n++] = b;
        }
    }

    /// <summary>Strict base-10 parse: optional '-', digits only, overflow is an error.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static bool TryParseInt64(ReadOnlySpan<byte> s, out long value)
    {
        value = 0;
        if (s.IsEmpty || s.Length > 20) return false;
        bool negative = s[0] == (byte)'-';
        int i = negative ? 1 : 0;
        if (i == s.Length) return false;
        ulong acc = 0;
        for (; i < s.Length; i++)
        {
            uint d = (uint)(s[i] - '0');
            if (d > 9) return false;
            if (acc > (ulong.MaxValue - d) / 10) return false;
            acc = acc * 10 + d;
        }

        if (negative)
        {
            if (acc > (ulong)long.MaxValue + 1) return false;
            value = (long)(0 - acc);
        }
        else
        {
            if (acc > long.MaxValue) return false;
            value = (long)acc;
        }

        return true;
    }

    /// <summary>Reads the mandatory CRLF that terminates a bulk payload.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static ParseStatus TryReadCrlf(ref SequenceReader<byte> reader)
    {
        if (reader.Remaining < 2) return ParseStatus.Incomplete;
        if (reader.TryRead(out byte cr) && cr == (byte)'\r' && reader.TryRead(out byte lf) && lf == (byte)'\n')
            return ParseStatus.Complete;
        return ParseStatus.Error;
    }
}
