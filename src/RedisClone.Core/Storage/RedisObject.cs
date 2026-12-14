using System.Globalization;

namespace RedisClone.Storage;

public enum RedisType : byte
{
    String,
    List,
    Hash,
    Set,
    SortedSet,
    Stream,
}

/// <summary>Base class of every stored value.</summary>
public abstract class RedisObject
{
    public abstract RedisType Type { get; }

    /// <summary>What OBJECT ENCODING reports.</summary>
    public abstract string Encoding { get; }

    /// <summary>Deep copy, used to take a consistent snapshot for persistence without fork().</summary>
    public abstract RedisObject Clone();

    public static string TypeName(RedisType t) => t switch
    {
        RedisType.String => "string",
        RedisType.List => "list",
        RedisType.Hash => "hash",
        RedisType.Set => "set",
        RedisType.SortedSet => "zset",
        RedisType.Stream => "stream",
        _ => "none",
    };
}

/// <summary>
/// A string value. Like Redis it has two encodings: raw bytes, or a 64-bit integer that INCR can
/// mutate in place without allocating a new byte[] on every increment.
/// </summary>
public sealed class RedisString : RedisObject
{
    private byte[]? _bytes;
    private long _integer;
    private bool _raw;

    public RedisString(byte[] bytes) => _bytes = bytes;

    public RedisString(long value) => _integer = value;

    /// <summary>
    /// Like Redis' tryObjectEncoding: a value that is a canonical 64-bit integer ("123", not "0123" or
    /// "+1") is stored as a long. Saves memory and makes a following INCR allocation-free.
    /// </summary>
    public static RedisString FromBytes(ReadOnlySpan<byte> value) =>
        value.Length is > 0 and <= 20 && Protocol.RespParsing.TryParseInt64(value, out long n) && IsCanonicalInteger(value)
            ? new RedisString(n)
            : new RedisString(value.ToArray());

    public override RedisType Type => RedisType.String;

    public bool IsInteger => _bytes is null;

    public override string Encoding => _bytes is null ? "int" : _bytes.Length <= 44 && !_raw ? "embstr" : "raw";

    public long Integer => _integer;

    public int Length => _bytes?.Length ?? FormattedLength(_integer);

    /// <summary>Returns the bytes, materialising the integer encoding when needed (allocates).</summary>
    public byte[] GetBytes() => _bytes ?? System.Text.Encoding.ASCII.GetBytes(_integer.ToString(CultureInfo.InvariantCulture));

    /// <summary>Writes the value into <paramref name="scratch"/> if int-encoded, else returns the stored bytes.</summary>
    public ReadOnlySpan<byte> AsSpan(Span<byte> scratch)
    {
        if (_bytes is not null) return _bytes;
        _integer.TryFormat(scratch, out int n, provider: CultureInfo.InvariantCulture);
        return scratch[..n];
    }

    public bool TryGetInteger(out long value)
    {
        if (_bytes is null)
        {
            value = _integer;
            return true;
        }

        return Protocol.RespParsing.TryParseInt64(_bytes, out value) && IsCanonicalInteger(_bytes);
    }

    public void SetInteger(long value)
    {
        _bytes = null;
        _integer = value;
    }

    /// <summary>Replaces the value after an in-place edit (APPEND, SETRANGE): Redis reports such strings as "raw".</summary>
    public void SetBytes(byte[] bytes, bool modifiedInPlace = true)
    {
        _bytes = bytes;
        _raw = modifiedInPlace;
    }

    public override RedisObject Clone() => _bytes is null ? new RedisString(_integer) : new RedisString(_bytes); // byte[] values are immutable once stored

    /// <summary>"007" or "-0" parse as integers but are not canonical; Redis keeps those as strings.</summary>
    private static bool IsCanonicalInteger(ReadOnlySpan<byte> s) =>
        s.Length > 0 && !(s.Length > 1 && s[0] == (byte)'0') && !(s.Length > 1 && s[0] == (byte)'-' && s[1] == (byte)'0');

    private static int FormattedLength(long v)
    {
        Span<byte> tmp = stackalloc byte[20];
        v.TryFormat(tmp, out int n, provider: CultureInfo.InvariantCulture);
        return n;
    }
}
