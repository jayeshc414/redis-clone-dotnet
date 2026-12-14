using System.Buffers;
using System.Globalization;
using System.Text;

namespace RedisClone.Protocol;

/// <summary>A materialised RESP value (any RESP2 or RESP3 type). Used by tests, tools and replication.</summary>
public sealed class RespValue
{
    public RespPrefix Type { get; init; }

    /// <summary>Payload of string-like types (simple, bulk, error, verbatim, big number); null for a null bulk.</summary>
    public byte[]? Bytes { get; init; }

    public long Integer { get; init; }
    public double Double { get; init; }
    public bool Boolean { get; init; }

    /// <summary>Elements of aggregates; for maps, keys and values alternate. Null for a null array.</summary>
    public RespValue[]? Items { get; init; }

    /// <summary>RESP3 attributes that preceded this value, if any.</summary>
    public RespValue? Attributes { get; init; }

    public bool IsNull => Type == RespPrefix.Null
        || (Type == RespPrefix.BulkString && Bytes is null)
        || (Type == RespPrefix.Array && Items is null);

    public string? AsString() => Bytes is null ? null : Encoding.UTF8.GetString(Bytes);

    public override string ToString() => Type switch
    {
        RespPrefix.Integer => Integer.ToString(CultureInfo.InvariantCulture),
        RespPrefix.Double => Double.ToString("R", CultureInfo.InvariantCulture),
        RespPrefix.Boolean => Boolean ? "true" : "false",
        RespPrefix.Null => "(nil)",
        RespPrefix.Array or RespPrefix.Set or RespPrefix.Push or RespPrefix.Map or RespPrefix.Attribute =>
            Items is null ? "(nil)" : $"[{string.Join(", ", Items.Select(i => i.ToString()))}]",
        _ => AsString() ?? "(nil)",
    };
}

/// <summary>
/// General RESP2/RESP3 frame reader (both directions: it also reads server replies). It validates a
/// complete frame without allocating (<see cref="TrySkip"/>) and can optionally materialise it
/// (<see cref="TryRead"/>). Nested aggregates are bounded by <see cref="RespLimits.MaxNestingDepth"/>.
/// </summary>
public static class RespReader
{
    /// <summary>Checks that a complete frame is present and advances past it. Allocation-free.</summary>
    public static ParseStatus TrySkip(ref ReadOnlySequence<byte> buffer)
    {
        var reader = new SequenceReader<byte>(buffer);
        var status = ReadFrame(ref reader, materialize: false, depth: 0, out _);
        if (status == ParseStatus.Complete) buffer = buffer.Slice(reader.Position);
        return status;
    }

    /// <summary>Reads one complete frame and advances past it.</summary>
    public static ParseStatus TryRead(ref ReadOnlySequence<byte> buffer, out RespValue? value)
    {
        var reader = new SequenceReader<byte>(buffer);
        var status = ReadFrame(ref reader, materialize: true, depth: 0, out value);
        if (status == ParseStatus.Complete) buffer = buffer.Slice(reader.Position);
        else value = null;
        return status;
    }

    public static RespValue Parse(ReadOnlySpan<byte> bytes)
    {
        var seq = new ReadOnlySequence<byte>(bytes.ToArray());
        var status = TryRead(ref seq, out var value);
        if (status != ParseStatus.Complete) throw new FormatException($"RESP parse failed: {status}");
        return value!;
    }

    private static ParseStatus ReadFrame(ref SequenceReader<byte> reader, bool materialize, int depth, out RespValue? value)
    {
        value = null;
        if (depth > RespLimits.MaxNestingDepth) return ParseStatus.Error;
        if (!reader.TryRead(out byte prefixByte)) return ParseStatus.Incomplete;
        var prefix = (RespPrefix)prefixByte;

        switch (prefix)
        {
            case RespPrefix.SimpleString:
            case RespPrefix.Error:
            case RespPrefix.BigNumber:
            {
                var s = ReadLine(ref reader, out var line);
                if (s != ParseStatus.Complete) return s;
                if (materialize) value = new RespValue { Type = prefix, Bytes = line.ToArray() };
                return ParseStatus.Complete;
            }

            case RespPrefix.Integer:
            {
                var s = RespParsing.TryReadInteger(ref reader, out long n);
                if (s != ParseStatus.Complete) return s;
                if (materialize) value = new RespValue { Type = prefix, Integer = n };
                return ParseStatus.Complete;
            }

            case RespPrefix.Double:
            {
                var s = ReadLine(ref reader, out var line);
                if (s != ParseStatus.Complete) return s;
                if (!TryParseDouble(line, out double d)) return ParseStatus.Error;
                if (materialize) value = new RespValue { Type = prefix, Double = d };
                return ParseStatus.Complete;
            }

            case RespPrefix.Boolean:
            {
                var s = ReadLine(ref reader, out var line);
                if (s != ParseStatus.Complete) return s;
                if (line.Length != 1) return ParseStatus.Error;
                byte b = line.FirstSpan[0];
                if (b != (byte)'t' && b != (byte)'f') return ParseStatus.Error;
                if (materialize) value = new RespValue { Type = prefix, Boolean = b == (byte)'t' };
                return ParseStatus.Complete;
            }

            case RespPrefix.Null:
            {
                var s = RespParsing.TryReadCrlf(ref reader);
                if (s != ParseStatus.Complete) return s;
                if (materialize) value = new RespValue { Type = prefix };
                return ParseStatus.Complete;
            }

            case RespPrefix.BulkString:
            case RespPrefix.BlobError:
            case RespPrefix.VerbatimString:
            {
                var s = RespParsing.TryReadInteger(ref reader, out long len);
                if (s != ParseStatus.Complete) return s;
                if (len == -1 && prefix == RespPrefix.BulkString)
                {
                    if (materialize) value = new RespValue { Type = prefix };
                    return ParseStatus.Complete;
                }

                if (len < 0 || len > RespLimits.MaxBulkLength) return ParseStatus.Error;
                if (reader.Remaining < len + 2) return ParseStatus.Incomplete;
                var payload = reader.UnreadSequence.Slice(0, len);
                reader.Advance(len);
                s = RespParsing.TryReadCrlf(ref reader);
                if (s != ParseStatus.Complete) return s;
                if (materialize) value = new RespValue { Type = prefix, Bytes = payload.ToArray() };
                return ParseStatus.Complete;
            }

            case RespPrefix.Array:
            case RespPrefix.Set:
            case RespPrefix.Push:
            case RespPrefix.Map:
            case RespPrefix.Attribute:
            {
                var s = RespParsing.TryReadInteger(ref reader, out long count);
                if (s != ParseStatus.Complete) return s;
                if (count == -1 && prefix == RespPrefix.Array)
                {
                    if (materialize) value = new RespValue { Type = prefix };
                    return ParseStatus.Complete;
                }

                bool isMapLike = prefix is RespPrefix.Map or RespPrefix.Attribute;
                if (count < 0 || count > RespLimits.MaxMultiBulkLength) return ParseStatus.Error;
                long elements = isMapLike ? count * 2 : count;
                RespValue[]? items = materialize ? new RespValue[elements] : null;
                for (long i = 0; i < elements; i++)
                {
                    s = ReadFrame(ref reader, materialize, depth + 1, out var item);
                    if (s != ParseStatus.Complete) return s;
                    if (items is not null) items[i] = item!;
                }

                if (prefix == RespPrefix.Attribute)
                {
                    // Attributes decorate the next value: read it and attach them.
                    s = ReadFrame(ref reader, materialize, depth + 1, out var decorated);
                    if (s != ParseStatus.Complete) return s;
                    if (materialize)
                    {
                        value = new RespValue
                        {
                            Type = decorated!.Type, Bytes = decorated.Bytes, Integer = decorated.Integer,
                            Double = decorated.Double, Boolean = decorated.Boolean, Items = decorated.Items,
                            Attributes = new RespValue { Type = RespPrefix.Attribute, Items = items },
                        };
                    }

                    return ParseStatus.Complete;
                }

                if (materialize) value = new RespValue { Type = prefix, Items = items };
                return ParseStatus.Complete;
            }

            default:
                return ParseStatus.Error;
        }
    }

    private static ParseStatus ReadLine(ref SequenceReader<byte> reader, out ReadOnlySequence<byte> line)
    {
        if (!reader.TryReadTo(out line, (byte)'\r', advancePastDelimiter: true))
        {
            return reader.Remaining > RespLimits.MaxInlineLength ? ParseStatus.Error : ParseStatus.Incomplete;
        }

        if (!reader.TryRead(out byte lf)) return ParseStatus.Incomplete;
        return lf == (byte)'\n' ? ParseStatus.Complete : ParseStatus.Error;
    }

    internal static bool TryParseDouble(in ReadOnlySequence<byte> line, out double value)
    {
        Span<byte> tmp = stackalloc byte[64];
        if (line.Length > tmp.Length) { value = 0; return false; }
        line.CopyTo(tmp);
        return TryParseDouble(tmp[..(int)line.Length], out value);
    }

    /// <summary>Parses doubles the way Redis does, accepting inf/-inf/+inf (case-insensitive).</summary>
    public static bool TryParseDouble(ReadOnlySpan<byte> s, out double value)
    {
        value = 0;
        if (s.IsEmpty || s.Length > 64) return false;
        if (Ascii.EqualsIgnoreCase(s, "inf"u8) || Ascii.EqualsIgnoreCase(s, "+inf"u8) || Ascii.EqualsIgnoreCase(s, "infinity"u8))
        {
            value = double.PositiveInfinity;
            return true;
        }

        if (Ascii.EqualsIgnoreCase(s, "-inf"u8) || Ascii.EqualsIgnoreCase(s, "-infinity"u8))
        {
            value = double.NegativeInfinity;
            return true;
        }

        // Reject whitespace and other things double.TryParse would tolerate.
        foreach (byte b in s)
        {
            if (!((uint)(b - '0') <= 9 || b is (byte)'.' or (byte)'-' or (byte)'+' or (byte)'e' or (byte)'E')) return false;
        }

        return double.TryParse(s, NumberStyles.Float, CultureInfo.InvariantCulture, out value) && !double.IsNaN(value);
    }
}
