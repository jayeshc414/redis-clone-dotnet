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

    public long Calls { get; internal set; }
    public long MicrosecondsTotal { get; internal set; }

    public bool IsWrite => (Flags & CommandFlags.Write) != 0;

    public bool CheckArity(int argc) => Arity > 0 ? argc == Arity : argc >= -Arity;

    /// <summary>Visits the key argument indexes for this invocation.</summary>
    public int GetKeyIndexes(int argc, Span<int> destination)
    {
        if (FirstKey <= 0) return 0;
        int last = LastKey < 0 ? argc + LastKey : LastKey;
        int n = 0;
        for (int i = FirstKey; i <= last && i < argc && n < destination.Length; i += KeyStep) destination[n++] = i;
        return n;
    }
}
