namespace RedisClone.Protocol;

/// <summary>First byte of every RESP frame. RESP2 types are the first five; the rest are RESP3.</summary>
public enum RespPrefix : byte
{
    SimpleString = (byte)'+',
    Error = (byte)'-',
    Integer = (byte)':',
    BulkString = (byte)'$',
    Array = (byte)'*',

    // RESP3
    Null = (byte)'_',
    Double = (byte)',',
    Boolean = (byte)'#',
    BlobError = (byte)'!',
    VerbatimString = (byte)'=',
    BigNumber = (byte)'(',
    Map = (byte)'%',
    Set = (byte)'~',
    Attribute = (byte)'|',
    Push = (byte)'>',
}

/// <summary>Outcome of a parse attempt over a buffer that may not yet hold a full frame.</summary>
public enum ParseStatus
{
    /// <summary>A complete frame was consumed.</summary>
    Complete,
    /// <summary>More bytes are needed; nothing was consumed.</summary>
    Incomplete,
    /// <summary>The input violates the protocol; the connection should be closed.</summary>
    Error,
}

/// <summary>Hard limits that protect the server from hostile or broken clients (same defaults as Redis).</summary>
public static class RespLimits
{
    public const int MaxBulkLength = 512 * 1024 * 1024;   // proto-max-bulk-len
    public const int MaxMultiBulkLength = 1024 * 1024;    // max arguments in one command
    public const int MaxInlineLength = 64 * 1024;         // PROTO_INLINE_MAX_SIZE
    public const int MaxNestingDepth = 64;
}
