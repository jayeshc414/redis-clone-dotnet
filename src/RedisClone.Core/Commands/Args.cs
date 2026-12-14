using System.Runtime.CompilerServices;
using System.Text;
using RedisClone.Protocol;

namespace RedisClone.Commands;

/// <summary>Allocation-free helpers for reading command arguments.</summary>
public static class Args
{
    /// <summary>Case-insensitive ASCII comparison against an upper-case literal such as "EX"u8.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool Is(ReadOnlyMemory<byte> arg, ReadOnlySpan<byte> upperLiteral) =>
        Ascii.EqualsIgnoreCase(arg.Span, upperLiteral);

    public static bool TryLong(ReadOnlyMemory<byte> arg, out long value) => RespParsing.TryParseInt64(arg.Span, out value);

    public static bool TryDouble(ReadOnlyMemory<byte> arg, out double value) => RespReader.TryParseDouble(arg.Span, out value);

    /// <summary>Copies an argument for storage. Required: arguments alias the network buffer.</summary>
    public static byte[] Copy(ReadOnlyMemory<byte> arg) => arg.ToArray();

    public static string Text(ReadOnlyMemory<byte> arg) => Encoding.UTF8.GetString(arg.Span);

    /// <summary>Writes "-ERR value is not an integer..." and returns false when the argument is not an integer.</summary>
    public static bool ReadLong(CommandContext ctx, ReadOnlyMemory<byte> arg, out long value)
    {
        if (TryLong(arg, out value)) return true;
        ctx.Writer.WriteRaw(Errors.NotInteger);
        return false;
    }
}
