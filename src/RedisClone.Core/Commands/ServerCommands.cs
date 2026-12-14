using System.Diagnostics;
using System.Globalization;
using System.Runtime;
using System.Text;
using RedisClone.Server;
using RedisClone.Storage;
using static RedisClone.Commands.CommandFlags;

namespace RedisClone.Commands;

/// <summary>Connection and server commands: PING, HELLO, INFO, CONFIG, CLIENT, SELECT...</summary>
public static class ServerCommands
{
    public static void Register(CommandTable t)
    {
        t.Add("ping", -1, Fast | PubSub, 0, 0, 0, Ping);
        t.Add("echo", 2, Fast, 0, 0, 0, Echo);
        t.Add("quit", -1, Fast | PubSub | NoAuth | NoMulti, 0, 0, 0, Quit);
        t.Add("hello", -1, Fast | NoAuth | NoMulti, 0, 0, 0, Hello);
        t.Add("auth", -2, Fast | NoAuth | NoMulti, 0, 0, 0, Auth);
        t.Add("select", 2, Fast, 0, 0, 0, Select);
        t.Add("info", -1, Global, 0, 0, 0, Info);
        t.Add("config", -2, Admin | Global, 0, 0, 0, Config);
        t.Add("command", -1, Global, 0, 0, 0, Command);
        t.Add("client", -2, Admin | Global, 0, 0, 0, Client);
        t.Add("time", 1, Fast, 0, 0, 0, Time);
        t.Add("dbsize", 1, ReadOnly | Fast | Global, 0, 0, 0, DbSize);
        t.Add("flushdb", -1, Write | Global, 0, 0, 0, FlushDb);
        t.Add("flushall", -1, Write | Global, 0, 0, 0, FlushAll);
        t.Add("debug", -2, Admin | Global, 0, 0, 0, Debug);
        t.Add("reset", 1, Fast | PubSub | NoAuth | NoMulti | Global, 0, 0, 0, Reset);
    }

    private static void Ping(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        var w = ctx.Writer;
        if (a.Length > 2)
        {
            w.WriteError(Errors.WrongArgs("ping"));
            return;
        }

        // RESP2 clients in subscribe mode get PING as a push-style array (Redis quirk).
        if (ctx.Client.SubscriptionCount > 0 && !w.IsResp3)
        {
            w.WriteArrayHeader(2);
            w.WriteBulkString("pong"u8);
            w.WriteBulkString(a.Length == 2 ? a[1].Span : ReadOnlySpan<byte>.Empty);
            return;
        }

        if (a.Length == 2) w.WriteBulkString(a[1].Span);
        else w.WriteRaw("+PONG\r\n"u8);
    }

    private static void Echo(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a) => ctx.Writer.WriteBulkString(a[1].Span);

    private static void Quit(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        ctx.Writer.WriteOk();
        ctx.Client.CloseRequested = true;
    }

    private static void Hello(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        var w = ctx.Writer;
        int proto = w.Protocol;
        int i = 1;
        if (a.Length > 1)
        {
            if (!Args.TryLong(a[1], out long requested))
            {
                w.WriteError("ERR Protocol version is not an integer or out of range");
                return;
            }

            if (requested is < 2 or > 3)
            {
                w.WriteError("NOPROTO unsupported protocol version");
                return;
            }

            proto = (int)requested;
            i = 2;
        }

        for (; i < a.Length; i++)
        {
            if (Args.Is(a[i], "AUTH"u8) && i + 2 < a.Length)
            {
                if (!CheckPassword(ctx, a[i + 2]))
                {
                    w.WriteError("WRONGPASS invalid username-password pair or user is disabled.");
                    return;
                }

                i += 2;
            }
            else if (Args.Is(a[i], "SETNAME"u8) && i + 1 < a.Length)
            {
                ctx.Client.Name = Args.Text(a[++i]);
            }
            else
            {
                w.WriteError($"ERR Syntax error in HELLO option '{Args.Text(a[i])}'");
                return;
            }
        }

        if (!ctx.Client.Authenticated)
        {
            w.WriteError("NOAUTH HELLO must be called with the client already authenticated, otherwise the HELLO <proto> AUTH <user> <pass> option can be used to authenticate the client and select the RESP protocol version at the same time");
            return;
        }

        w.Protocol = proto;
        w.WriteMapHeader(7);
        w.WriteBulkString("server"u8); w.WriteBulkString("redis"u8);
        w.WriteBulkString("version"u8); w.WriteBulkString(ctx.Server.Version);
        w.WriteBulkString("proto"u8); w.WriteInteger(proto);
        w.WriteBulkString("id"u8); w.WriteInteger(ctx.Client.Id);
        w.WriteBulkString("mode"u8); w.WriteBulkString("standalone"u8);
        w.WriteBulkString("role"u8); w.WriteBulkString(ctx.Config.ReplicaOf is null ? "master"u8 : "replica"u8);
        w.WriteBulkString("modules"u8); w.WriteEmptyArray();
    }

    private static void Auth(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (a.Length > 3)
        {
            ctx.Writer.WriteRaw(Errors.Syntax);
            return;
        }

        if (ctx.Config.RequirePass is null)
        {
            ctx.Writer.WriteError("ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?");
            return;
        }

        if (CheckPassword(ctx, a[^1])) ctx.Writer.WriteOk();
        else ctx.Writer.WriteError("WRONGPASS invalid username-password pair or user is disabled.");
    }

    private static bool CheckPassword(CommandContext ctx, ReadOnlyMemory<byte> password)
    {
        var expected = ctx.Config.RequirePass;
        if (expected is null)
        {
            ctx.Client.Authenticated = true;
            return true;
        }

        // Constant-time comparison so response timing does not leak how many leading bytes matched.
        bool ok = System.Security.Cryptography.CryptographicOperations.FixedTimeEquals(Encoding.UTF8.GetBytes(expected), password.Span);
        if (ok) ctx.Client.Authenticated = true;
        return ok;
    }

    private static void Select(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!Args.TryLong(a[1], out long db))
        {
            ctx.Writer.WriteRaw(Errors.NotInteger);
            return;
        }

        if (db < 0 || db >= ctx.Config.Databases)
        {
            ctx.Writer.WriteRaw(Errors.DbIndexOutOfRange);
            return;
        }

        ctx.Client.DbIndex = (int)db;
        ctx.Writer.WriteOk();
    }

    private static void Time(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        long micros = ctx.Server.Time.GetUtcNow().ToUnixTimeMilliseconds() * 1000 + (Stopwatch.GetTimestamp() / (Stopwatch.Frequency / 1_000_000) % 1000);
        ctx.Writer.WriteArrayHeader(2);
        ctx.Writer.WriteBulkString(micros / 1_000_000);
        ctx.Writer.WriteBulkString(micros % 1_000_000);
    }

    private static void DbSize(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a) =>
        ctx.Writer.WriteInteger(ctx.Server.Executor.Shards.Sum(s => (long)s.Databases[ctx.Client.DbIndex].Count));

    private static bool ParseFlushMode(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (a.Length == 1) return true;
        if (a.Length == 2 && (Args.Is(a[1], "ASYNC"u8) || Args.Is(a[1], "SYNC"u8))) return true;
        ctx.Writer.WriteRaw(Errors.Syntax);
        return false;
    }

    private static void FlushDb(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!ParseFlushMode(ctx, a)) return;
        foreach (var shard in ctx.Server.Executor.Shards)
        {
            shard.Databases[ctx.Client.DbIndex].Clear();
            shard.Watches.TouchAll(ctx.Client.DbIndex);
        }

        ctx.Dirty++;
        ctx.Writer.WriteOk();
    }

    private static void FlushAll(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (!ParseFlushMode(ctx, a)) return;
        foreach (var shard in ctx.Server.Executor.Shards)
        {
            foreach (var db in shard.Databases)
            {
                db.Clear();
                shard.Watches.TouchAll(db.Index);
            }
        }

        ctx.Dirty++;
        ctx.Writer.WriteOk();
    }

    private static void Reset(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        var c = ctx.Client;
        c.DbIndex = 0;
        foreach (var shard in ctx.Server.Executor.Shards) shard.Watches.UnwatchAll(c);
        c.Transaction = null;
        c.Writer.Protocol = 2;
        c.Name = null;
        c.Authenticated = ctx.Config.RequirePass is null;
        ctx.Server.PubSub.UnsubscribeAll(c, notify: false);
        ctx.Writer.WriteSimpleString("RESET"u8);
    }

    private static void Debug(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        if (Args.Is(a[1], "SLEEP"u8) && a.Length == 3 && Args.TryDouble(a[2], out double seconds))
        {
            Thread.Sleep(TimeSpan.FromSeconds(seconds)); // deliberately blocks the executor, like Redis
            ctx.Writer.WriteOk();
        }
        else if (Args.Is(a[1], "REHASHING"u8))
        {
            ctx.Writer.WriteBulkString($"rehashing={ctx.Db.Keys.IsRehashing} buckets={ctx.Db.Keys.BucketCount} keys={ctx.Db.Count}");
        }
        else if (Args.Is(a[1], "SET-ACTIVE-EXPIRE"u8))
        {
            ctx.Writer.WriteOk();
        }
        else if (Args.Is(a[1], "POPULATE"u8) && a.Length is >= 3 and <= 5 && Args.TryLong(a[2], out long count) && count >= 0)
        {
            // DEBUG POPULATE count [prefix] [size]: "key:N" → "value:N" (padded to size), skipping existing keys.
            string prefix = a.Length >= 4 ? Args.Text(a[3]) : "key";
            long size = 0;
            if (a.Length == 5 && (!Args.TryLong(a[4], out size) || size < 0))
            {
                ctx.Writer.WriteError("ERR value is out of range");
                return;
            }

            for (long i = 0; i < count; i++)
            {
                var key = System.Text.Encoding.ASCII.GetBytes($"{prefix}:{i}");
                var target = ctx.Server.Executor.ShardFor(key).Databases[ctx.Client.DbIndex];
                if (target.Peek(key) is not null) continue;
                var value = System.Text.Encoding.ASCII.GetBytes($"value:{i}");
                if (size > 0) System.Array.Resize(ref value, (int)size);
                target.Add(key, new Storage.RedisString(value));
            }

            ctx.Dirty++; // deterministic given the same dataset, so the command itself is logged
            ctx.Writer.WriteOk();
        }
        else
        {
            ctx.Writer.WriteError("ERR DEBUG subcommand not supported");
        }
    }

    // ---------------------------------------------------------------- CONFIG

    private static void Config(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        var w = ctx.Writer;
        if (Args.Is(a[1], "GET"u8) && a.Length >= 3)
        {
            var matches = new List<(string, string)>();
            for (int i = 2; i < a.Length; i++)
            {
                var pattern = a[i].Span;
                foreach (var name in ctx.Config.Names)
                {
                    if (GlobMatcher.IsMatch(pattern, Encoding.ASCII.GetBytes(name), ignoreCase: true) && ctx.Config.TryGet(name, out var v))
                    {
                        if (!matches.Exists(m => m.Item1 == name)) matches.Add((name, v));
                    }
                }
            }

            w.WriteMapHeader(matches.Count);
            foreach (var (k, v) in matches)
            {
                w.WriteBulkString(k);
                w.WriteBulkString(v);
            }
        }
        else if (Args.Is(a[1], "SET"u8) && a.Length >= 4 && a.Length % 2 == 0)
        {
            for (int i = 2; i < a.Length; i += 2)
            {
                var err = ctx.Config.TrySet(Args.Text(a[i]), Args.Text(a[i + 1]));
                if (err is not null)
                {
                    w.WriteError(err);
                    return;
                }
            }

            foreach (var hook in ctx.Server.ConfigChangedHooks) hook();
            w.WriteOk();
        }
        else if (Args.Is(a[1], "RESETSTAT"u8) && a.Length == 2)
        {
            foreach (var shard in ctx.Server.Executor.Shards) System.Array.Clear(shard.CommandStats);

            w.WriteOk();
        }
        else if (Args.Is(a[1], "REWRITE"u8))
        {
            w.WriteError("ERR The server is running without a config file");
        }
        else
        {
            w.WriteError($"ERR unknown subcommand or wrong number of arguments for '{Args.Text(a[1])}'. Try CONFIG HELP.");
        }
    }

    // ---------------------------------------------------------------- COMMAND

    private static void Command(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        var w = ctx.Writer;
        var table = ctx.Server.Commands;
        if (a.Length == 1)
        {
            w.WriteArrayHeader(table.Count);
            foreach (var def in table.All) WriteCommandInfo(w, def);
        }
        else if (Args.Is(a[1], "COUNT"u8))
        {
            w.WriteInteger(table.Count);
        }
        else if (Args.Is(a[1], "INFO"u8))
        {
            w.WriteArrayHeader(a.Length - 2);
            for (int i = 2; i < a.Length; i++)
            {
                var def = table.Find(a[i].Span);
                if (def is null) w.WriteNullArray();
                else WriteCommandInfo(w, def);
            }
        }
        else if (Args.Is(a[1], "DOCS"u8))
        {
            w.WriteMapHeader(0);
        }
        else if (Args.Is(a[1], "GETKEYS"u8) && a.Length >= 3)
        {
            var def = table.Find(a[2].Span);
            if (def is null)
            {
                w.WriteError("ERR Invalid command specified");
                return;
            }

            Span<int> idx = stackalloc int[256];
            int n = def.GetKeyIndexes(a[2..], idx);
            w.WriteArrayHeader(n);
            for (int i = 0; i < n; i++) w.WriteBulkString(a[idx[i] + 2].Span);
        }
        else
        {
            w.WriteError($"ERR unknown subcommand '{Args.Text(a[1])}'. Try COMMAND HELP.");
        }
    }

    private static void WriteCommandInfo(Protocol.RespWriter w, CommandDef def)
    {
        // name, arity, flags, first key, last key, step (the RESP2-era 6-element form; clients accept it)
        w.WriteArrayHeader(6);
        w.WriteBulkString(def.Name);
        w.WriteInteger(def.Arity);
        var flags = new List<string>();
        if (def.IsWrite) flags.Add("write");
        if ((def.Flags & ReadOnly) != 0) flags.Add("readonly");
        if ((def.Flags & Fast) != 0) flags.Add("fast");
        if ((def.Flags & Admin) != 0) flags.Add("admin");
        if ((def.Flags & PubSub) != 0) flags.Add("pubsub");
        w.WriteSetHeader(flags.Count);
        foreach (var f in flags) w.WriteSimpleString(f);
        w.WriteInteger(def.FirstKey);
        w.WriteInteger(def.LastKey);
        w.WriteInteger(def.KeyStep);
    }

    // ---------------------------------------------------------------- CLIENT

    private static void Client(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        var w = ctx.Writer;
        var c = ctx.Client;
        if (Args.Is(a[1], "ID"u8))
        {
            w.WriteInteger(c.Id);
        }
        else if (Args.Is(a[1], "SETNAME"u8) && a.Length == 3)
        {
            if (a[2].Span.ContainsAny((byte)' ', (byte)'\n'))
            {
                w.WriteError("ERR Client names cannot contain spaces, newlines or special characters.");
                return;
            }

            c.Name = a[2].Length == 0 ? null : Args.Text(a[2]);
            w.WriteOk();
        }
        else if (Args.Is(a[1], "GETNAME"u8))
        {
            if (c.Name is null) w.WriteNull();
            else w.WriteBulkString(c.Name);
        }
        else if (Args.Is(a[1], "SETINFO"u8) && a.Length == 4)
        {
            if (Args.Is(a[2], "LIB-NAME"u8)) c.LibName = Args.Text(a[3]);
            else if (Args.Is(a[2], "LIB-VER"u8)) c.LibVersion = Args.Text(a[3]);
            else
            {
                w.WriteError($"ERR Unrecognized option '{Args.Text(a[2])}'");
                return;
            }

            w.WriteOk();
        }
        else if (Args.Is(a[1], "LIST"u8))
        {
            var sb = new StringBuilder();
            foreach (var s in ctx.Server.Clients.Values.OrderBy(x => x.Id)) sb.Append(DescribeClient(s)).Append('\n');
            w.WriteVerbatimText(sb.ToString());
        }
        else if (Args.Is(a[1], "INFO"u8))
        {
            w.WriteVerbatimText(DescribeClient(c) + "\n");
        }
        else if (Args.Is(a[1], "KILL"u8) && a.Length >= 3)
        {
            int killed = 0;
            bool byId = a.Length == 4 && Args.Is(a[2], "ID"u8);
            string target = Args.Text(a[byId ? 3 : 2]);
            foreach (var s in ctx.Server.Clients.Values)
            {
                if (byId ? s.Id.ToString(CultureInfo.InvariantCulture) == target : s.Address == target)
                {
                    s.CloseRequested = true;
                    if (s.CurrentBlock is { } blocked && blocked.Kill()) ctx.Server.Unblocks.OnUnblocked();
                    if (s != c) s.CloseConnection?.Invoke(s);
                    killed++;
                }
            }

            if (a.Length == 3)
            {
                if (killed == 0) w.WriteError("ERR No such client");
                else w.WriteOk();
            }
            else
            {
                w.WriteInteger(killed);
            }
        }
        else if (Args.Is(a[1], "NO-EVICT"u8) || Args.Is(a[1], "NO-TOUCH"u8) || Args.Is(a[1], "REPLY"u8))
        {
            w.WriteOk();
        }
        else
        {
            w.WriteError($"ERR unknown subcommand '{Args.Text(a[1])}'. Try CLIENT HELP.");
        }
    }

    private static string DescribeClient(ClientSession s)
    {
        long now = Environment.TickCount64;
        return string.Create(CultureInfo.InvariantCulture,
            $"id={s.Id} addr={s.Address} laddr={s.LocalAddress} fd=0 name={s.Name} age={(now - s.CreatedAtMs) / 1000} idle={(now - s.LastInteractionMs) / 1000} flags={(s.IsReplica ? "S" : s.CurrentBlock is { IsWaiting: true } ? "b" : "N")} db={s.DbIndex} sub={s.Channels.Count} psub={s.Patterns.Count} multi={(s.Transaction is { InMulti: true } t ? t.Queued.Count : -1)} cmd={s.LastCommand} resp={s.Writer.Protocol} lib-name={s.LibName} lib-ver={s.LibVersion}");
    }

    // ---------------------------------------------------------------- INFO

    private static void Info(CommandContext ctx, ReadOnlySpan<ReadOnlyMemory<byte>> a)
    {
        var sections = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        for (int i = 1; i < a.Length; i++) sections.Add(Args.Text(a[i]));
        ctx.Writer.WriteVerbatimText(BuildInfo(ctx.Server, sections));
    }

    public static string BuildInfo(ServerState server, HashSet<string> sections)
    {
        bool all = sections.Count == 0 || sections.Contains("all") || sections.Contains("everything") || sections.Contains("default");
        bool Want(string s) => all || sections.Contains(s);
        var sb = new StringBuilder();
        var inv = CultureInfo.InvariantCulture;
        var shards = server.Executor.Shards;

        if (Want("server"))
        {
            var uptime = server.Time.GetUtcNow() - server.StartedAt;
            sb.Append("# Server\r\n");
            sb.Append(inv, $"redis_version:{server.Version}\r\n");
            sb.Append("redis_mode:standalone\r\n");
            sb.Append(inv, $"implementation:redis-clone-dotnet\r\n");
            sb.Append(inv, $"dotnet_version:{Environment.Version}\r\n");
            sb.Append(inv, $"os:{System.Runtime.InteropServices.RuntimeInformation.OSDescription}\r\n");
            sb.Append(inv, $"arch_bits:{IntPtr.Size * 8}\r\n");
            sb.Append(inv, $"process_id:{Environment.ProcessId}\r\n");
            sb.Append(inv, $"run_id:{server.RunId}\r\n");
            sb.Append(inv, $"tcp_port:{server.Config.Port}\r\n");
            sb.Append(inv, $"uptime_in_seconds:{(long)uptime.TotalSeconds}\r\n");
            sb.Append(inv, $"uptime_in_days:{(long)uptime.TotalDays}\r\n");
            sb.Append(inv, $"hz:{server.Config.Hz}\r\n");
            sb.Append(inv, $"execution_mode:{(server.Config.Mode == ExecutionMode.Single ? "single" : "sharded")}\r\n");
            sb.Append(inv, $"shards:{shards.Count}\r\n");
            sb.Append(inv, $"aot:{(!System.Runtime.CompilerServices.RuntimeFeature.IsDynamicCodeSupported ? "yes" : "no")}\r\n");
            sb.Append("\r\n");
        }

        if (Want("clients"))
        {
            sb.Append("# Clients\r\n");
            sb.Append(inv, $"connected_clients:{server.Clients.Count}\r\n");
            sb.Append(inv, $"blocked_clients:{server.Unblocks.BlockedCount}\r\n");
            sb.Append(inv, $"maxclients:{server.Config.MaxClients}\r\n");
            sb.Append(inv, $"pubsub_clients:{server.Clients.Values.Count(c => c.SubscriptionCount > 0)}\r\n");
            sb.Append("\r\n");
        }

        if (Want("memory"))
        {
            var gc = GC.GetGCMemoryInfo();
            using var proc = Process.GetCurrentProcess();
            sb.Append("# Memory\r\n");
            sb.Append(inv, $"used_memory:{GC.GetTotalMemory(false)}\r\n");
            sb.Append(inv, $"used_memory_rss:{proc.WorkingSet64}\r\n");
            sb.Append(inv, $"used_memory_peak:{proc.PeakWorkingSet64}\r\n");
            sb.Append(inv, $"gc_heap_size:{gc.HeapSizeBytes}\r\n");
            sb.Append(inv, $"gc_fragmented_bytes:{gc.FragmentedBytes}\r\n");
            sb.Append(inv, $"gc_gen0_collections:{GC.CollectionCount(0)}\r\n");
            sb.Append(inv, $"gc_gen1_collections:{GC.CollectionCount(1)}\r\n");
            sb.Append(inv, $"gc_gen2_collections:{GC.CollectionCount(2)}\r\n");
            sb.Append(inv, $"gc_pause_time_percentage:{gc.PauseTimePercentage}\r\n");
            sb.Append(inv, $"gc_total_pause_ms:{(long)GC.GetTotalPauseDuration().TotalMilliseconds}\r\n");
            sb.Append(inv, $"gc_server:{(GCSettings.IsServerGC ? 1 : 0)}\r\n");
            sb.Append("maxmemory:0\r\nmaxmemory_policy:noeviction\r\n");
            sb.Append("\r\n");
        }

        foreach (var provider in server.InfoProviders)
        {
            var text = provider(Want);
            if (text is not null) sb.Append(text);
        }

        if (Want("stats"))
        {
            long cmds = 0, hits = 0, misses = 0, expired = 0, ops = 0;
            foreach (var s in shards)
            {
                cmds += s.CommandsProcessed;
                hits += s.KeyspaceHits;
                misses += s.KeyspaceMisses;
                ops += s.InstantaneousOpsPerSec;
                foreach (var db in s.Databases) expired += db.ExpiredKeys;
            }

            sb.Append("# Stats\r\n");
            sb.Append(inv, $"total_connections_received:{server.TotalConnections}\r\n");
            sb.Append(inv, $"total_commands_processed:{cmds}\r\n");
            sb.Append(inv, $"instantaneous_ops_per_sec:{ops}\r\n");
            sb.Append(inv, $"rejected_connections:{server.RejectedConnections}\r\n");
            if (server.Replication is { } repl)
            {
                var (full, ok, err) = repl.SyncStats;
                sb.Append(inv, $"sync_full:{full}\r\nsync_partial_ok:{ok}\r\nsync_partial_err:{err}\r\n");
            }

            sb.Append(inv, $"expired_keys:{expired}\r\n");
            sb.Append(inv, $"keyspace_hits:{hits}\r\n");
            sb.Append(inv, $"keyspace_misses:{misses}\r\n");
            sb.Append(inv, $"pubsub_channels:{server.PubSub.ChannelCount}\r\n");
            sb.Append(inv, $"pubsub_patterns:{server.PubSub.PatternCount}\r\n");
            sb.Append("\r\n");
        }

        if (Want("replication"))
        {
            sb.Append(server.ReplicationInfo?.Invoke() ?? "# Replication\r\nrole:master\r\nconnected_slaves:0\r\n\r\n");
        }

        if (Want("cpu"))
        {
            using var proc = Process.GetCurrentProcess();
            sb.Append("# CPU\r\n");
            sb.Append(inv, $"used_cpu_sys:{proc.PrivilegedProcessorTime.TotalSeconds:F6}\r\n");
            sb.Append(inv, $"used_cpu_user:{proc.UserProcessorTime.TotalSeconds:F6}\r\n");
            sb.Append("\r\n");
        }

        if (Want("commandstats"))
        {
            sb.Append("# Commandstats\r\n");
            foreach (var def in server.Commands.All.OrderBy(d => d.Name, StringComparer.Ordinal))
            {
                long calls = 0, usec = 0;
                foreach (var shard in shards)
                {
                    calls += shard.CommandStats[def.Id].Calls;
                    usec += shard.CommandStats[def.Id].Microseconds;
                }

                if (calls == 0) continue;
                sb.Append(inv, $"cmdstat_{def.Name}:calls={calls},usec={usec},usec_per_call={(double)usec / calls:F2}\r\n");
            }

            sb.Append("\r\n");
        }

        if (Want("keyspace"))
        {
            sb.Append("# Keyspace\r\n");
            for (int i = 0; i < server.Config.Databases; i++)
            {
                long keys = 0, expires = 0;
                foreach (var s in shards)
                {
                    keys += s.Databases[i].Count;
                    expires += s.Databases[i].ExpiringCount;
                }

                if (keys > 0) sb.Append(inv, $"db{i}:keys={keys},expires={expires},avg_ttl=0\r\n");
            }
        }

        return sb.ToString();
    }
}
