using System.Globalization;

namespace RedisClone.Server;

/// <summary>How the sharded executor runs a pipeline whose keys live on several shards.</summary>
public enum PipelineOrdering
{
    /// <summary>One command after another, like Redis: other clients observe a client's writes in order.</summary>
    Strict,
    /// <summary>Keyed commands on different shards run in parallel; replies are still returned in order.</summary>
    Relaxed,
}

public enum ExecutionMode
{
    /// <summary>One executor thread owns the whole keyspace (the Redis model).</summary>
    Single,
    /// <summary>N executor threads, each owning a hash-partition of the keyspace.</summary>
    Sharded,
}

public enum AppendFsync
{
    Always,
    EverySec,
    No,
}

/// <summary>
/// Server configuration, settable from the command line (<c>--port 7000</c>) and at runtime through
/// CONFIG GET/SET. Names and value formats follow redis.conf.
/// </summary>
public sealed class ServerConfig
{
    private readonly Dictionary<string, Param> _params = new(StringComparer.OrdinalIgnoreCase);

    public ServerConfig()
    {
        Add("port", () => Port.ToString(CultureInfo.InvariantCulture), v => Port = ParseInt(v, 0, 65535), mutable: false);
        Add("bind", () => Bind, v => Bind = v, mutable: false);
        Add("databases", () => Databases.ToString(CultureInfo.InvariantCulture), v => Databases = ParseInt(v, 1, 1024), mutable: false);
        Add("hz", () => Hz.ToString(CultureInfo.InvariantCulture), v => Hz = ParseInt(v, 1, 500));
        Add("maxclients", () => MaxClients.ToString(CultureInfo.InvariantCulture), v => MaxClients = ParseInt(v, 1, 1_000_000));
        Add("timeout", () => IdleTimeoutSeconds.ToString(CultureInfo.InvariantCulture), v => IdleTimeoutSeconds = ParseInt(v, 0, int.MaxValue));
        Add("requirepass", () => RequirePass ?? "", v => RequirePass = v.Length == 0 ? null : v);
        Add("pipeline-ordering", () => PipelineOrdering.ToString().ToLowerInvariant(), v => PipelineOrdering = ParseEnum<PipelineOrdering>(v));
        Add("execution-mode", () => Mode == ExecutionMode.Single ? "single" : "sharded", v => Mode = ParseEnum<ExecutionMode>(v), mutable: false);
        Add("shards", () => Shards.ToString(CultureInfo.InvariantCulture), v => Shards = ParseInt(v, 1, 64), mutable: false);
        Add("dir", () => Dir, v => Dir = v);
        Add("dbfilename", () => DbFilename, v => DbFilename = v);
        Add("appendonly", () => AppendOnly ? "yes" : "no", v => AppendOnly = ParseBool(v));
        Add("appendfilename", () => AppendFilename, v => AppendFilename = v, mutable: false);
        Add("appenddirname", () => AppendDirName, v => AppendDirName = v, mutable: false);
        Add("appendfsync", () => AppendFsync.ToString().ToLowerInvariant(), v => AppendFsync = ParseEnum<AppendFsync>(v));
        Add("auto-aof-rewrite-percentage", () => AutoAofRewritePercentage.ToString(CultureInfo.InvariantCulture), v => AutoAofRewritePercentage = ParseInt(v, 0, int.MaxValue));
        Add("auto-aof-rewrite-min-size", () => AutoAofRewriteMinSize.ToString(CultureInfo.InvariantCulture), v => AutoAofRewriteMinSize = ParseLong(v));
        Add("save", () => SaveRules, v => SaveRules = Persistence.SaveRule.Normalize(v));
        Add("aof-load-truncated", () => AofLoadTruncated ? "yes" : "no", v => AofLoadTruncated = ParseBool(v));
        Add("aof-use-rdb-preamble", () => "yes", _ => { });
        Add("replicaof", () => ReplicaOf ?? "", v => ReplicaOf = v.Length == 0 || v.Equals("no one", StringComparison.OrdinalIgnoreCase) ? null : v, mutable: false);
        Add("masterauth", () => MasterAuth ?? "", v => MasterAuth = v.Length == 0 ? null : v);
        Add("repl-backlog-size", () => ReplBacklogSize.ToString(CultureInfo.InvariantCulture), v => ReplBacklogSize = ParseInt(v, 16 * 1024, int.MaxValue));
        Add("repl-ping-replica-period", () => ReplPingReplicaPeriod.ToString(CultureInfo.InvariantCulture), v => ReplPingReplicaPeriod = ParseInt(v, 1, int.MaxValue));
        Add("repl-timeout", () => ReplTimeout.ToString(CultureInfo.InvariantCulture), v => ReplTimeout = ParseInt(v, 1, int.MaxValue));
        Add("replica-read-only", () => ReplicaReadOnly ? "yes" : "no", v => ReplicaReadOnly = ParseBool(v));
        Add("client-output-buffer-limit", () => $"normal 0 0 0 replica {ReplicaOutputLimit} 67108864 60 pubsub {PubSubOutputLimit} 8388608 60", _ => { });
        Add("proto-max-bulk-len", () => Protocol.RespLimits.MaxBulkLength.ToString(CultureInfo.InvariantCulture), _ => { }, mutable: false);
        Add("maxmemory", () => "0", _ => { });
        Add("maxmemory-policy", () => "noeviction", _ => { });
        Add("loglevel", () => LogLevel, v => LogLevel = v);
    }

    public int Port { get; set; } = 6379;
    public string Bind { get; set; } = "0.0.0.0";
    public int Databases { get; set; } = 16;
    public int Hz { get; set; } = 10;
    public int MaxClients { get; set; } = 10_000;
    public int IdleTimeoutSeconds { get; set; }
    public string? RequirePass { get; set; }
    public ExecutionMode Mode { get; set; } = ExecutionMode.Single;
    public int Shards { get; set; } = Math.Max(1, Environment.ProcessorCount - 1);
    public PipelineOrdering PipelineOrdering { get; set; } = PipelineOrdering.Strict;
    public string Dir { get; set; } = ".";
    public string DbFilename { get; set; } = "dump.rcdb";
    public bool AppendOnly { get; set; }
    public string AppendFilename { get; set; } = "appendonly.aof";
    public string AppendDirName { get; set; } = "appendonlydir";
    public AppendFsync AppendFsync { get; set; } = AppendFsync.EverySec;
    public int AutoAofRewritePercentage { get; set; } = 100;
    public long AutoAofRewriteMinSize { get; set; } = 64L * 1024 * 1024;
    /// <summary>"seconds changes" pairs, e.g. "3600 1 300 100 60 10000"; empty disables automatic snapshots.</summary>
    public string SaveRules { get; set; } = "";
    public bool AofLoadTruncated { get; set; } = true;
    public string? ReplicaOf { get; set; }
    public bool ReplicaReadOnly { get; set; } = true;
    public string? MasterAuth { get; set; }
    /// <summary>Bytes of replication stream kept for partial resynchronisation (PSYNC CONTINUE).</summary>
    public int ReplBacklogSize { get; set; } = 1024 * 1024;
    public int ReplPingReplicaPeriod { get; set; } = 10;
    public int ReplTimeout { get; set; } = 60;
    /// <summary>A replica whose unsent stream exceeds this is dropped (it then needs a full resync).</summary>
    public long ReplicaOutputLimit { get; set; } = 256L * 1024 * 1024;
    public long PubSubOutputLimit { get; set; } = 32L * 1024 * 1024;
    public string LogLevel { get; set; } = "notice";

    public IEnumerable<string> Names => _params.Keys;

    public bool TryGet(string name, out string value)
    {
        if (_params.TryGetValue(name, out var p))
        {
            value = p.Get();
            return true;
        }

        value = "";
        return false;
    }

    /// <summary>Sets a value; returns an error message or null.</summary>
    public string? TrySet(string name, string value, bool startup = false)
    {
        if (!_params.TryGetValue(name, out var p)) return $"ERR Unknown option or number of arguments for CONFIG SET - '{name}'";
        if (!p.Mutable && !startup) return $"ERR CONFIG SET failed (possibly related to argument '{name}') - can't set immutable config";
        try
        {
            p.Set(value);
            return null;
        }
        catch (FormatException ex)
        {
            return $"ERR CONFIG SET failed (possibly related to argument '{name}') - {ex.Message}";
        }
    }

    /// <summary>Parses redis-server style arguments: <c>--port 7000 --appendonly yes</c>.</summary>
    public static ServerConfig FromArgs(string[] args)
    {
        var cfg = new ServerConfig();
        for (int i = 0; i < args.Length; i++)
        {
            var a = args[i];
            if (!a.StartsWith("--", StringComparison.Ordinal)) throw new ArgumentException($"Unexpected argument '{a}'");
            var name = a[2..];
            var values = new List<string>();
            while (i + 1 < args.Length && !args[i + 1].StartsWith("--", StringComparison.Ordinal)) values.Add(args[++i]);
            var err = cfg.TrySet(name, string.Join(' ', values), startup: true);
            if (err is not null) throw new ArgumentException(err);
        }

        return cfg;
    }

    private void Add(string name, Func<string> get, Action<string> set, bool mutable = true) =>
        _params[name] = new Param(get, set, mutable);

    private static int ParseInt(string v, int min, int max)
    {
        if (!int.TryParse(v, NumberStyles.Integer, CultureInfo.InvariantCulture, out int n) || n < min || n > max)
            throw new FormatException($"argument must be between {min} and {max} inclusive");
        return n;
    }

    private static long ParseLong(string v) =>
        long.TryParse(v, NumberStyles.Integer, CultureInfo.InvariantCulture, out long n) && n >= 0 ? n : throw new FormatException("argument must be a non-negative integer");

    private static bool ParseBool(string v) => v.ToLowerInvariant() switch
    {
        "yes" => true,
        "no" => false,
        _ => throw new FormatException("argument must be 'yes' or 'no'"),
    };

    private static T ParseEnum<T>(string v) where T : struct, Enum =>
        Enum.TryParse<T>(v, ignoreCase: true, out var r) && Enum.IsDefined(r) ? r : throw new FormatException("argument(s) must be one of the following: " + string.Join(", ", Enum.GetNames<T>()).ToLowerInvariant());

    private sealed record Param(Func<string> Get, Action<string> Set, bool Mutable);
}
