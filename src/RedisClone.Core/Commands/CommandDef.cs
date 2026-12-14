namespace RedisClone.Commands;

[Flags]
public enum CommandFlags
{
    None = 0,
    /// <summary>May modify the dataset: propagated to AOF/replicas, rejected on read-only replicas.</summary>
    Write = 1 << 0,
    ReadOnly = 1 << 1,
    Admin = 1 << 2,
    Fast = 1 << 3,
    /// <summary>Allowed while a RESP2 client is in subscribe mode.</summary>
    PubSub = 1 << 4,
    /// <summary>Not queued inside MULTI; executed immediately (MULTI, EXEC, DISCARD, WATCH...).</summary>
    NoMulti = 1 << 5,
    /// <summary>Touches state outside one keyspace shard (FLUSHALL, KEYS, INFO, pub/sub...).</summary>
    Global = 1 << 6,
    /// <summary>Allowed before AUTH.</summary>
    NoAuth = 1 << 7,
}

/// <summary>Handler signature: arguments include the command name at index 0.</summary>
public delegate void CommandHandler(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> args);

/// <summary>Finds key positions for commands whose keys depend on arguments (numkeys).</summary>
public delegate int KeyFinder(ReadOnlySpan<ReadOnlyMemory<byte>> args, Span<int> destination);

/// <summary>
/// Static description of a command, with the same arity and key-spec conventions as Redis'
/// command table: arity &gt; 0 is exact, arity &lt; 0 is a minimum; keys are at positions
/// FirstKey..LastKey (negative LastKey counts from the end) stepping by KeyStep.
/// </summary>
public sealed class CommandDef
{
    public CommandDef(string name, int arity, CommandFlags flags, int firstKey, int lastKey, int keyStep, CommandHandler handler)
    {
        Name = name.ToLowerInvariant();
        Arity = arity;
        Flags = flags;
        FirstKey = firstKey;
        LastKey = lastKey;
        KeyStep = keyStep;
        Handler = handler;
    }

    public string Name { get; }
    public int Arity { get; }
    public CommandFlags Flags { get; }
    public int FirstKey { get; }
    public int LastKey { get; }
    public int KeyStep { get; }
    public CommandHandler Handler { get; }

    /// <summary>Dense index assigned by the table; per-shard statistics are arrays indexed by it.</summary>
    public int Id { get; internal set; } = -1;

    public bool IsWrite => (Flags & CommandFlags.Write) != 0;

    public bool CheckArity(int argc) => Arity > 0 ? argc == Arity : argc >= -Arity;

    /// <summary>Visits the key argument indexes for this invocation.</summary>
    /// <summary>Set for commands like ZUNIONSTORE whose key count is an argument.</summary>
    public KeyFinder? KeyFinder { get; set; }

    /// <summary>Key positions in <paramref name="args"/> (args[0] is the command name).</summary>
    public int GetKeyIndexes(ReadOnlySpan<ReadOnlyMemory<byte>> args, Span<int> destination) =>
        KeyFinder is { } f ? f(args, destination) : GetKeyIndexes(args.Length, destination);

    /// <summary>"numkeys" convention: args[numKeysAt] = N, keys follow; optional extra key positions before it.</summary>
    public static KeyFinder NumKeys(int numKeysAt, params int[] fixedKeys) => (args, dest) =>
    {
        int n = 0;
        foreach (int k in fixedKeys)
        {
            if (k < args.Length && n < dest.Length) dest[n++] = k;
        }

        if (numKeysAt >= args.Length || !Args.TryLong(args[numKeysAt], out long count) || count < 0) return n;
        if (numKeysAt + count >= args.Length) return n; // numkeys overruns the arguments: the handler reports the error
        for (long i = 0; i < count && numKeysAt + 1 + i < args.Length && n < dest.Length; i++) dest[n++] = (int)(numKeysAt + 1 + i);
        return n;
    };

    public int GetKeyIndexes(int argc, Span<int> destination)
    {
        if (FirstKey <= 0) return 0;
        int last = LastKey < 0 ? argc + LastKey : LastKey;
        int n = 0;
        for (int i = FirstKey; i <= last && i < argc && n < destination.Length; i += KeyStep) destination[n++] = i;
        return n;
    }
}
