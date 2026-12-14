using System.Runtime.CompilerServices;
using RedisClone.Buffers;

namespace RedisClone.Protocol;

/// <summary>
/// The commands parsed from one socket read, reused for the lifetime of a connection.
/// <para>
/// Arguments are stored flat as <see cref="ReadOnlyMemory{T}"/> slices that point straight into the
/// pipe's receive buffers, so parsing a command allocates nothing. The slices are only valid until the
/// connection calls <c>PipeReader.AdvanceTo</c>, which it does after the whole batch has executed.
/// Arguments that straddle two buffer segments are copied into <see cref="Arena"/>.
/// </para>
/// </summary>
public sealed class RequestBatch : IDisposable
{
    private ReadOnlyMemory<byte>[] _args = new ReadOnlyMemory<byte>[64];
    private int[] _starts = new int[16];
    private int[] _counts = new int[16];
    private int _argCount;
    private int _commandCount;
    private int _pendingStart = -1;

    public ByteArena Arena { get; } = new();

    public int Count => _commandCount;

    /// <summary>Arguments of command <paramref name="index"/>; element 0 is the command name.</summary>
    public ReadOnlySpan<ReadOnlyMemory<byte>> this[int index]
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            if ((uint)index >= (uint)_commandCount) throw new ArgumentOutOfRangeException(nameof(index));
            return new ReadOnlySpan<ReadOnlyMemory<byte>>(_args, _starts[index], _counts[index]);
        }
    }

    internal void BeginCommand(int expectedArgs)
    {
        _pendingStart = _argCount;
        if (_args.Length - _argCount < expectedArgs)
        {
            Array.Resize(ref _args, Math.Max(_args.Length * 2, _argCount + expectedArgs));
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void AddArg(ReadOnlyMemory<byte> arg)
    {
        if (_argCount == _args.Length) Array.Resize(ref _args, _args.Length * 2);
        _args[_argCount++] = arg;
    }

    internal void EndCommand()
    {
        int count = _argCount - _pendingStart;
        if (count == 0)
        {
            _pendingStart = -1;
            return; // empty command (blank inline line, "*0"): Redis silently ignores it
        }

        if (_commandCount == _starts.Length)
        {
            Array.Resize(ref _starts, _starts.Length * 2);
            Array.Resize(ref _counts, _counts.Length * 2);
        }

        _starts[_commandCount] = _pendingStart;
        _counts[_commandCount] = count;
        _commandCount++;
        _pendingStart = -1;
    }

    /// <summary>Undo a partially parsed command (the rest of it has not arrived yet).</summary>
    internal void AbortCommand()
    {
        if (_pendingStart < 0) return;
        _args.AsSpan(_pendingStart, _argCount - _pendingStart).Clear();
        _argCount = _pendingStart;
        _pendingStart = -1;
    }

    /// <summary>Drops the last parsed command (the replica link handles REPLCONF GETACK itself).</summary>
    internal void RemoveLast()
    {
        if (_commandCount == 0) return;
        _commandCount--;
        int start = _starts[_commandCount];
        _args.AsSpan(start, _argCount - start).Clear();
        _argCount = start;
    }

    /// <summary>Forget all commands. Clears the slices so the GC is not kept from reclaiming pipe memory.</summary>
    public void Reset()
    {
        _args.AsSpan(0, _argCount).Clear();
        _argCount = 0;
        _commandCount = 0;
        _pendingStart = -1;
        Arena.Reset();
    }

    public void Dispose() => Reset();
}
