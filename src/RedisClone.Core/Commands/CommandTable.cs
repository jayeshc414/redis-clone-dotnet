using System.Text;
using RedisClone.Storage;

namespace RedisClone.Commands;

/// <summary>
/// Case-insensitive command lookup without allocation: the name is upper-cased into a stack buffer and
/// probed through the dictionary's span-based alternate lookup.
/// </summary>
public sealed class CommandTable
{
    private readonly Dictionary<byte[], CommandDef> _commands = new(ByteArrayComparer.Instance);
    private readonly Dictionary<byte[], CommandDef>.AlternateLookup<ReadOnlySpan<byte>> _lookup;

    public CommandTable() => _lookup = _commands.GetAlternateLookup<ReadOnlySpan<byte>>();

    public int Count => _commands.Count;

    public IEnumerable<CommandDef> All => _commands.Values;

    /// <summary>Upper bound of <see cref="CommandDef.Id"/>: sizes per-shard statistics arrays.</summary>
    public int IdLimit { get; private set; }

    public void Add(CommandDef def)
    {
        if (def.Id < 0) def.Id = IdLimit++;
        _commands[Encoding.ASCII.GetBytes(def.Name.ToUpperInvariant())] = def;
    }

    public void Add(string name, int arity, CommandFlags flags, int firstKey, int lastKey, int step, CommandHandler handler) =>
        Add(new CommandDef(name, arity, flags, firstKey, lastKey, step, handler));

    public CommandDef? Find(ReadOnlySpan<byte> name)
    {
        if (name.Length > 32) return null;
        Span<byte> upper = stackalloc byte[name.Length];
        System.Text.Ascii.ToUpper(name, upper, out _);
        return _lookup.TryGetValue(upper, out var def) ? def : null;
    }

    public static CommandTable CreateDefault()
    {
        var t = new CommandTable();
        ServerCommands.Register(t);
        KeyCommands.Register(t);
        StringCommands.Register(t);
        ListCommands.Register(t);
        HashCommands.Register(t);
        SetCommands.Register(t);
        SortedSetCommands.Register(t);
        BlockingCommands.Register(t);
        StreamCommands.Register(t);
        PubSubCommands.Register(t);
        TransactionCommands.Register(t);
        PersistenceCommands.Register(t);
        ReplicationCommands.Register(t);

        // Commands whose keys are counted by an argument.
        t.Find("zunionstore"u8)!.KeyFinder = CommandDef.NumKeys(2, 1);
        t.Find("zinterstore"u8)!.KeyFinder = CommandDef.NumKeys(2, 1);
        t.Find("sintercard"u8)!.KeyFinder = CommandDef.NumKeys(1);
        return t;
    }
}
