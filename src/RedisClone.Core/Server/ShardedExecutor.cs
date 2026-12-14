using System.Buffers;
using System.IO.Hashing;
using System.Runtime.CompilerServices;
using RedisClone.Commands;
using RedisClone.Protocol;

namespace RedisClone.Server;

/// <summary>
/// Shared-nothing multi-core execution (the Dragonfly / KeyDB-style alternative to Redis' single thread).
/// The keyspace is partitioned into N shards by a hash of the key (or of its <c>{hash tag}</c>); each
/// shard is owned by one thread, so single-key commands still run lock-free.
/// <list type="bullet">
/// <item>A pipelined batch is cut into runs of consecutive commands that target the same shard. Runs
/// execute one after another, which keeps Redis' per-client ordering guarantee.</item>
/// <item>Multi-key commands whose keys live on several shards pause exactly those shards at a
/// <see cref="ShardBarrier"/> and run on the coordinating thread. Barrier items are enqueued under one
/// lock, so every shard sees barriers in the same global order: no deadlock (the idea behind VLL).</item>
/// <item>Keyless global commands (DBSIZE, KEYS, FLUSHALL, EXEC, SAVE...) pause every shard.</item>
/// <item>Other cross-shard multi-key commands get <c>CROSSSLOT</c>, as in Redis Cluster; hash tags
/// co-locate keys that must be used together.</item>
/// </list>
/// </summary>
public sealed class ShardedExecutor : ICommandExecutor
{
    private static readonly byte[] CrossSlotError = "-CROSSSLOT Keys in request don't hash to the same slot\r\n"u8.ToArray();

    private readonly ServerState _server;
    private readonly ShardWorker[] _workers;
    private readonly Shard[] _shards;
    private readonly object _barrierOrder = new();
    private Timer? _cron;
    private int _cronRunning;

    [ThreadStatic] private static ClientSession? t_proxy;

    public ShardedExecutor(ServerState server, int shardCount)
    {
        if (shardCount is < 1 or > 64) throw new ArgumentOutOfRangeException(nameof(shardCount), "1..64 shards");
        _server = server;
        _shards = new Shard[shardCount];
        _workers = new ShardWorker[shardCount];
        for (int i = 0; i < shardCount; i++)
        {
            _shards[i] = new Shard(server, i);
            _workers[i] = new ShardWorker(server, _shards[i], runServerCron: false);
        }
    }

    public IReadOnlyList<Shard> Shards => _shards;

    /// <summary>Counters for INFO / benchmarks: how batches were routed.</summary>
    public long SingleShardRuns => Interlocked.Read(ref _singleRuns);
    public long CoordinatedCommands => Interlocked.Read(ref _coordinated);
    private long _singleRuns;
    private long _coordinated;

    public Shard ShardFor(ReadOnlySpan<byte> key) => _shards[IndexFor(key)];

    private int IndexFor(ReadOnlySpan<byte> key) => (int)(XxHash3.HashToUInt64(HashTag(key)) % (ulong)_shards.Length);

    /// <summary>Redis Cluster hash tags: if the key has "{...}" with a non-empty body, only the body is hashed.</summary>
    public static ReadOnlySpan<byte> HashTag(ReadOnlySpan<byte> key)
    {
        int open = key.IndexOf((byte)'{');
        if (open < 0) return key;
        int close = key[(open + 1)..].IndexOf((byte)'}');
        return close > 0 ? key.Slice(open + 1, close) : key;
    }

    public void Start()
    {
        foreach (var w in _workers) w.Start();
        int interval = Math.Max(1, 1000 / _server.Config.Hz);
        _cron = new Timer(_ => ServerCron(), null, interval, interval);
    }

    /// <summary>Server-wide cron hooks (save rules, AOF rewrite) need every shard paused.</summary>
    private void ServerCron()
    {
        if (_server.CronHooks.Count == 0 || Interlocked.CompareExchange(ref _cronRunning, 1, 0) != 0) return;
        RunExclusiveAsync(() =>
        {
            long now = _server.NowMs;
            foreach (var hook in _server.CronHooks) hook(now);
        }).ContinueWith(t =>
        {
            if (t.Exception is { } ex) Console.Error.WriteLine($"server cron failed: {ex.InnerException?.Message}");
            Volatile.Write(ref _cronRunning, 0);
        }, TaskScheduler.Default);
    }

    // ------------------------------------------------------------------ routing

    private enum Route : byte { Single, Global, Split, Coordinated, CrossSlot }

    private Route Classify(ClientSession client, ReadOnlySpan<ReadOnlyMemory<byte>> args, out int shard, out ulong mask)
    {
        mask = 0;
        shard = (int)((ulong)client.Id % (ulong)_shards.Length); // "home" shard for keyless commands
        var def = _server.Commands.Find(args[0].Span);
        if (def is null || !def.CheckArity(args.Length)) return Route.Single; // the shard writes the error
        if (client.Transaction is { InMulti: true } && (def.Flags & CommandFlags.NoMulti) == 0) return Route.Single; // just queued
        if ((def.Flags & CommandFlags.Global) != 0) return Route.Global;

        int[]? rented = null;
        Span<int> idx = args.Length <= 128 ? stackalloc int[128] : (rented = ArrayPool<int>.Shared.Rent(args.Length));
        try
        {
            int n = def.GetKeyIndexes(args, idx);
            if (n == 0) return Route.Single;
            shard = IndexFor(args[idx[0]].Span);
            mask = 1UL << shard;
            for (int i = 1; i < n; i++) mask |= 1UL << IndexFor(args[idx[i]].Span);
            if ((mask & (mask - 1)) == 0) return Route.Single;
            return def.Name switch
            {
                "mget" or "mset" or "msetnx" or "del" or "unlink" or "exists" or "touch" => Route.Split,
                "watch" => Route.Coordinated, // shard-aware handler, needs the involved shards paused
                _ => Route.CrossSlot,
            };
        }
        finally
        {
            if (rented is not null) ArrayPool<int>.Shared.Return(rented);
        }
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public async ValueTask ExecuteAsync(ClientSession client, RequestBatch batch)
    {
        int i = 0;
        while (i < batch.Count)
        {
            var route = Classify(client, batch[i], out int shard, out ulong mask);
            if (route == Route.Single && _server.Config.PipelineOrdering == PipelineOrdering.Relaxed)
            {
                int end = ScatterableRunEnd(client, batch, i, out bool multiShard);
                if (multiShard)
                {
                    await ExecuteScatteredAsync(client, batch, i, end).ConfigureAwait(false);
                    i = end;
                    continue;
                }
            }

            if (route == Route.Single)
            {
                // Extend the run while the next commands target the same shard.
                int j = i + 1;
                while (j < batch.Count && Classify(client, batch[j], out int s2, out _) == Route.Single && s2 == shard) j++;
                var wait = client.Completion.WaitAsync();
                _workers[shard].EnqueueBatch(client, batch, i, j - i);
                Interlocked.Increment(ref _singleRuns);
                await wait.ConfigureAwait(false);
                i = j;
                continue;
            }

            Interlocked.Increment(ref _coordinated);
            if (route == Route.CrossSlot)
            {
                lock (client.OutputLock) client.Writer.WriteRaw(CrossSlotError);
            }
            else
            {
                if (route == Route.Global) mask = _shards.Length == 64 ? ulong.MaxValue : (1UL << _shards.Length) - 1;
                var barrier = Pause(mask);
                await barrier.AllArrived.ConfigureAwait(false);
                try
                {
                    RunCoordinated(client, batch, i, route, mask);
                }
                finally
                {
                    barrier.Release();
                }
            }

            i++;
        }
    }

    // ------------------------------------------------------------------ relaxed pipelines

    /// <summary>
    /// End of the run starting at <paramref name="start"/> that may execute in parallel: single-shard
    /// commands that have keys (keyless commands such as SELECT or MULTI change client state that later
    /// commands depend on, so they end the run), from a client not in MULTI or subscribe mode.
    /// </summary>
    private int ScatterableRunEnd(ClientSession client, RequestBatch batch, int start, out bool multiShard)
    {
        multiShard = false;
        if (client.Transaction is { InMulti: true } || client.SubscriptionCount > 0) return start;
        int first = -1;
        int j = start;
        Span<int> idx = stackalloc int[1];
        while (j < batch.Count)
        {
            var args = batch[j];
            if (Classify(client, args, out int s, out _) != Route.Single) break;
            var def = _server.Commands.Find(args[0].Span);
            if (def is null || def.GetKeyIndexes(args, idx) == 0 || def.Name == "watch") break;
            if (first < 0) first = s;
            else if (s != first) multiShard = true;
            j++;
        }

        return j;
    }

    private sealed class ScatterState(int shards)
    {
        public ClientSession[] Proxies { get; } = new ClientSession[shards];
        public ScatterPart[] Parts { get; } = Enumerable.Range(0, shards).Select(_ => new ScatterPart()).ToArray();
        public int[] Owner { get; set; } = new int[64];
    }

    /// <summary>
    /// Sends each shard its commands from [start, end) at once and runs them in parallel on per-shard
    /// proxy sessions, then stitches the replies back together in the original order.
    /// </summary>
    private async ValueTask ExecuteScatteredAsync(ClientSession client, RequestBatch batch, int start, int end)
    {
        var st = client.ExecutorState as ScatterState ?? (ScatterState)(client.ExecutorState = new ScatterState(_shards.Length));
        if (st.Owner.Length < end - start) st.Owner = new int[end - start];
        foreach (var p in st.Parts) p.Clear();
        for (int i = start; i < end; i++)
        {
            int s = IndexFor(FirstKey(batch[i]));
            st.Owner[i - start] = s;
            st.Parts[s].Add(i);
        }

        for (int s = 0; s < _shards.Length; s++)
        {
            if (st.Parts[s].Count == 0) continue;
            var proxy = st.Proxies[s] ??= new ClientSession(client.Address, client.LocalAddress);
            proxy.DbIndex = client.DbIndex;
            proxy.Authenticated = client.Authenticated;
            proxy.IsPrimaryLink = client.IsPrimaryLink;
            proxy.Writer.Protocol = client.Writer.Protocol;
            _workers[s].EnqueueScattered(proxy, batch, st.Parts[s]);
        }

        Interlocked.Increment(ref _scatteredRuns);
        for (int s = 0; s < _shards.Length; s++)
        {
            if (st.Parts[s].Count > 0) await st.Proxies[s].Completion.WaitAsync().ConfigureAwait(false);
        }

        // Merge: walk the commands in order, taking each reply from the shard that produced it.
        Span<int> cursor = stackalloc int[_shards.Length];
        Span<int> taken = stackalloc int[_shards.Length];
        lock (client.OutputLock)
        {
            for (int i = 0; i < end - start; i++)
            {
                int s = st.Owner[i];
                int replyEnd = st.Parts[s].ReplyEnds[taken[s]++];
                client.Output.Write(st.Proxies[s].Output.WrittenSpan[cursor[s]..replyEnd]);
                cursor[s] = replyEnd;
            }
        }

        for (int s = 0; s < _shards.Length; s++)
        {
            if (st.Parts[s].Count > 0) lock (st.Proxies[s].OutputLock) st.Proxies[s].Output.Reset();
        }
    }

    private ReadOnlySpan<byte> FirstKey(ReadOnlySpan<ReadOnlyMemory<byte>> args)
    {
        Span<int> idx = stackalloc int[1];
        _server.Commands.Find(args[0].Span)!.GetKeyIndexes(args, idx);
        return args[idx[0]].Span;
    }

    public long ScatteredRuns => Interlocked.Read(ref _scatteredRuns);
    private long _scatteredRuns;

    /// <summary>Enqueues a barrier on every shard in <paramref name="mask"/>, in one global order.</summary>
    private ShardBarrier Pause(ulong mask)
    {
        var barrier = new ShardBarrier(System.Numerics.BitOperations.PopCount(mask));
        lock (_barrierOrder)
        {
            for (int s = 0; s < _workers.Length; s++)
            {
                if ((mask & (1UL << s)) != 0) _workers[s].EnqueueBarrier(barrier);
            }
        }

        return barrier;
    }

    /// <summary>Runs one command on the coordinating thread while the shards in <paramref name="mask"/> are paused.</summary>
    private void RunCoordinated(ClientSession client, RequestBatch batch, int index, Route route, ulong mask)
    {
        int first = System.Numerics.BitOperations.TrailingZeroCount(mask);
        if (route == Route.Split)
        {
            lock (client.OutputLock) ExecuteSplit(client, batch[index], _server.NowMs);
            _shards[first].EndTurn();
        }
        else
        {
            // Global commands and shard-aware handlers reach other shards through Executor.Shards / ShardFor.
            _shards[first].ExecuteBatch(client, batch, index, 1, endTurn: true);
        }
    }

    public void ExecuteInline(ClientSession client, ReadOnlySpan<ReadOnlyMemory<byte>> args, long now)
    {
        switch (Classify(client, args, out int shard, out ulong mask))
        {
            case Route.Single:
                _shards[shard].Execute(client, args, now);
                break;
            case Route.Split:
                ExecuteSplit(client, args, now);
                break;
            case Route.CrossSlot:
                client.Writer.WriteRaw(CrossSlotError);
                break;
            default:
                _shards[mask == 0 ? 0 : System.Numerics.BitOperations.TrailingZeroCount(mask)].Execute(client, args, now);
                break;
        }
    }

    // ------------------------------------------------------------------ cross-shard multi-key commands

    /// <summary>
    /// Scatter/gather for MGET, MSET, MSETNX, DEL, UNLINK, EXISTS, TOUCH: each shard runs the same command
    /// over its own keys (through the normal path, so WATCH, stats and AOF propagation stay correct),
    /// replies are captured on a proxy session and merged. All involved shards are paused, so the whole
    /// command is atomic, as in Redis.
    /// </summary>
    private void ExecuteSplit(ClientSession client, ReadOnlySpan<ReadOnlyMemory<byte>> args, long now)
    {
        var def = _server.Commands.Find(args[0].Span)!;
        int step = def.KeyStep;
        string name = def.Name;
        var proxy = t_proxy ??= new ClientSession("shard-proxy");
        proxy.DbIndex = client.DbIndex;
        proxy.Authenticated = true;
        proxy.IsPrimaryLink = client.IsPrimaryLink;
        proxy.Writer.Protocol = client.Writer.Protocol;

        // Group key positions by shard, preserving order (and duplicates) inside each group.
        var groups = new List<int>?[_shards.Length];
        for (int i = 1; i < args.Length; i += step)
        {
            (groups[IndexFor(args[i].Span)] ??= []).Add(i);
        }

        if (name == "msetnx")
        {
            for (int i = 1; i < args.Length; i += 2)
            {
                if (ShardFor(args[i].Span).Databases[client.DbIndex].Get(args[i].Span, now) is not null)
                {
                    client.Writer.WriteInteger(0);
                    return;
                }
            }
        }

        RespValue?[]? mgetResults = name == "mget" ? new RespValue?[args.Length - 1] : null;
        long sum = 0;
        string subName = name == "msetnx" ? "MSET" : name.ToUpperInvariant();
        for (int s = 0; s < _shards.Length; s++)
        {
            if (groups[s] is not { } positions) continue;
            var sub = new ReadOnlyMemory<byte>[1 + (positions.Count * step)];
            sub[0] = System.Text.Encoding.ASCII.GetBytes(subName);
            int k = 1;
            foreach (int p in positions)
            {
                for (int x = 0; x < step; x++) sub[k++] = args[p + x];
            }

            _shards[s].Execute(proxy, sub, now);
            var reply = ReadReply(proxy);
            if (reply.Type == RespPrefix.Error)
            {
                // e.g. MISCONF / READONLY: same answer from every shard, report it once.
                client.Writer.WriteError(reply.AsString()!);
                return;
            }

            if (mgetResults is not null)
            {
                for (int i = 0; i < positions.Count; i++) mgetResults[positions[i] - 1] = reply.Items![i];
            }
            else if (reply.Type == RespPrefix.Integer)
            {
                sum += reply.Integer;
            }
        }

        var w = client.Writer;
        switch (name)
        {
            case "mget":
                w.WriteArrayHeader(mgetResults!.Length);
                foreach (var v in mgetResults)
                {
                    if (v is null || v.IsNull) w.WriteNull();
                    else w.WriteBulkString(v.Bytes!);
                }

                break;
            case "mset":
                w.WriteOk();
                break;
            case "msetnx":
                w.WriteInteger(1);
                break;
            default:
                w.WriteInteger(sum);
                break;
        }
    }

    private static RespValue ReadReply(ClientSession proxy)
    {
        var seq = new ReadOnlySequence<byte>(proxy.Output.WrittenMemory);
        RespReader.TryRead(ref seq, out var value);
        proxy.Output.Reset();
        return value!;
    }

    // ------------------------------------------------------------------ exclusive access

    public async Task RunExclusiveAsync(Action action)
    {
        var barrier = Pause(_shards.Length == 64 ? ulong.MaxValue : (1UL << _shards.Length) - 1);
        await barrier.AllArrived.ConfigureAwait(false);
        try
        {
            action();
        }
        finally
        {
            barrier.Release();
        }
    }

    public void Dispose()
    {
        _cron?.Dispose();
        foreach (var w in _workers) w.Dispose();
    }
}
