using System.Globalization;

namespace RedisClone.Dashboard.Services;

/// <summary>One command's line from INFO commandstats.</summary>
public sealed record CommandStat(string Name, long Calls, long Usec, double UsecPerCall);

/// <summary>A replica as listed by its primary ("slave0:ip=..,port=..,state=..,offset=..,lag=..").</summary>
public sealed record ReplicaInfo(string Ip, int Port, string State, long Offset, long LagSeconds)
{
    public string Endpoint => Endpoints.Format(Ip, Port);
}

/// <summary>
/// INFO parsed into sections of key/value pairs, with typed accessors for the fields the
/// dashboard shows. Missing fields read as zero or empty, so a server that leaves some out
/// (or a different Redis-compatible implementation) still renders.
/// </summary>
public sealed class InfoSnapshot
{
    private readonly Dictionary<string, Dictionary<string, string>> _sections;

    private InfoSnapshot(Dictionary<string, Dictionary<string, string>> sections) => _sections = sections;

    public static InfoSnapshot Empty { get; } = new([]);

    public static InfoSnapshot Parse(string? text)
    {
        var sections = new Dictionary<string, Dictionary<string, string>>(StringComparer.OrdinalIgnoreCase);
        var current = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        sections[""] = current;
        if (text is null) return new InfoSnapshot(sections);
        // RESP3 verbatim strings start with a three-letter format and a colon.
        if (text.StartsWith("txt:", StringComparison.Ordinal)) text = text[4..];

        foreach (var raw in text.Split('\n'))
        {
            var line = raw.TrimEnd('\r');
            if (line.Length == 0) continue;
            if (line[0] == '#')
            {
                var name = line[1..].Trim();
                if (!sections.TryGetValue(name, out current!)) sections[name] = current = new(StringComparer.OrdinalIgnoreCase);
                continue;
            }

            int colon = line.IndexOf(':');
            if (colon <= 0) continue;
            current[line[..colon]] = line[(colon + 1)..];
        }

        return new InfoSnapshot(sections);
    }

    public IReadOnlyDictionary<string, string> Section(string name) =>
        _sections.TryGetValue(name, out var s) ? s : new Dictionary<string, string>();

    /// <summary>Looks a field up in every section.</summary>
    public string Get(string field)
    {
        foreach (var s in _sections.Values)
        {
            if (s.TryGetValue(field, out var v)) return v;
        }

        return "";
    }

    public long GetLong(string field) => long.TryParse(Get(field), NumberStyles.Integer, CultureInfo.InvariantCulture, out var v) ? v : 0;

    public string Version => Get("redis_version");
    public string Implementation => Get("implementation") is { Length: > 0 } i ? i : "redis";
    public string Role => Get("role") is { Length: > 0 } r ? r : "master";
    public bool IsReplica => Role is "slave" or "replica";

    /// <summary>"single", "sharded ×4" or, for real Redis, "single-threaded".</summary>
    public string ExecutionMode
    {
        get
        {
            var mode = Get("execution_mode");
            if (mode.Length == 0) return "single-threaded";
            long shards = GetLong("shards");
            return mode == "sharded" && shards > 0 ? $"sharded ×{shards}" : mode;
        }
    }

    public long OpsPerSec => GetLong("instantaneous_ops_per_sec");
    public long TotalCommands => GetLong("total_commands_processed");
    public long ConnectedClients => GetLong("connected_clients");
    public long UsedMemory => GetLong("used_memory");
    public long UsedMemoryRss => GetLong("used_memory_rss");
    public long UptimeSeconds => GetLong("uptime_in_seconds");
    public long KeyspaceHits => GetLong("keyspace_hits");
    public long KeyspaceMisses => GetLong("keyspace_misses");

    /// <summary>Sum of keys over every "dbN:keys=..,expires=.." line.</summary>
    public long KeyCount
    {
        get
        {
            long total = 0;
            foreach (var (k, v) in Section("Keyspace"))
            {
                if (k.StartsWith("db", StringComparison.Ordinal)) total += ParseFields(v).GetValueOrDefault("keys");
            }

            return total;
        }
    }

    /// <summary>Commands ordered by number of calls, most called first.</summary>
    public IReadOnlyList<CommandStat> CommandStats
    {
        get
        {
            var list = new List<CommandStat>();
            foreach (var (k, v) in Section("Commandstats"))
            {
                if (!k.StartsWith("cmdstat_", StringComparison.Ordinal)) continue;
                var f = ParseFieldsRaw(v);
                list.Add(new CommandStat(
                    k["cmdstat_".Length..],
                    Long(f, "calls"),
                    Long(f, "usec"),
                    double.TryParse(f.GetValueOrDefault("usec_per_call"), NumberStyles.Float, CultureInfo.InvariantCulture, out var d) ? d : 0));
            }

            list.Sort((a, b) => b.Calls != a.Calls ? b.Calls.CompareTo(a.Calls) : string.CompareOrdinal(a.Name, b.Name));
            return list;
        }
    }

    public long ReplicationOffset => GetLong("master_repl_offset") is var o && o != 0 ? o : GetLong("slave_repl_offset");
    public string MasterHost => Get("master_host");
    public int MasterPort => (int)GetLong("master_port");
    public bool MasterLinkUp => Get("master_link_status") == "up";
    public long MasterLastIoSecondsAgo => GetLong("master_last_io_seconds_ago");

    /// <summary>Replicas a primary reports in its replication section.</summary>
    public IReadOnlyList<ReplicaInfo> Replicas
    {
        get
        {
            var list = new List<ReplicaInfo>();
            foreach (var (k, v) in Section("Replication"))
            {
                if (!k.StartsWith("slave", StringComparison.Ordinal) || !char.IsAsciiDigit(k[^1]) || !v.Contains("ip=", StringComparison.Ordinal)) continue;
                var f = ParseFieldsRaw(v);
                list.Add(new ReplicaInfo(f.GetValueOrDefault("ip") ?? "", (int)Long(f, "port"), f.GetValueOrDefault("state") ?? "", Long(f, "offset"), Long(f, "lag")));
            }

            return list;
        }
    }

    private static long Long(Dictionary<string, string> f, string key) =>
        long.TryParse(f.GetValueOrDefault(key), NumberStyles.Integer, CultureInfo.InvariantCulture, out var v) ? v : 0;

    private static Dictionary<string, long> ParseFields(string value)
    {
        var result = new Dictionary<string, long>(StringComparer.Ordinal);
        foreach (var (k, v) in ParseFieldsRaw(value))
        {
            if (long.TryParse(v, NumberStyles.Integer, CultureInfo.InvariantCulture, out var n)) result[k] = n;
        }

        return result;
    }

    private static Dictionary<string, string> ParseFieldsRaw(string value)
    {
        var result = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var part in value.Split(','))
        {
            int eq = part.IndexOf('=');
            if (eq > 0) result[part[..eq]] = part[(eq + 1)..];
        }

        return result;
    }
}
