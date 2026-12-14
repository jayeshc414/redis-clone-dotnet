namespace RedisClone.Commands;

/// <summary>Pre-encoded error replies, byte-for-byte identical to Redis so clients can match on them.</summary>
public static class Errors
{
    public static ReadOnlySpan<byte> WrongType => "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"u8;
    public static ReadOnlySpan<byte> NotInteger => "-ERR value is not an integer or out of range\r\n"u8;
    public static ReadOnlySpan<byte> NotFloat => "-ERR value is not a valid float\r\n"u8;
    public static ReadOnlySpan<byte> Syntax => "-ERR syntax error\r\n"u8;
    public static ReadOnlySpan<byte> Overflow => "-ERR increment or decrement would overflow\r\n"u8;
    public static ReadOnlySpan<byte> NoSuchKey => "-ERR no such key\r\n"u8;
    public static ReadOnlySpan<byte> DbIndexOutOfRange => "-ERR DB index is out of range\r\n"u8;
    public static ReadOnlySpan<byte> InvalidCursor => "-ERR invalid cursor\r\n"u8;
    public static ReadOnlySpan<byte> NaNOrInfinity => "-ERR increment would produce NaN or Infinity\r\n"u8;
    public static ReadOnlySpan<byte> OffsetOutOfRange => "-ERR offset is out of range\r\n"u8;
    public static ReadOnlySpan<byte> StringTooLong => "-ERR string exceeds maximum allowed size (proto-max-bulk-len)\r\n"u8;
    public static ReadOnlySpan<byte> IndexOutOfRange => "-ERR index out of range\r\n"u8;
    public static ReadOnlySpan<byte> NoAuth => "-NOAUTH Authentication required.\r\n"u8;

    public static string WrongArgs(string command) => $"ERR wrong number of arguments for '{command}' command";

    public static string InvalidExpire(string command) => $"ERR invalid expire time in '{command}' command";
}
