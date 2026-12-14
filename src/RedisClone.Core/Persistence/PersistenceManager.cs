using System.Diagnostics;
using System.Globalization;
using System.Text;
using RedisClone.Server;
using RedisClone.Storage;

namespace RedisClone.Persistence;

/// <summary>
/// Owns snapshots (SAVE/BGSAVE, save rules) and the multi-part AOF (appending, rewrite, loading).
/// Every public method except the INFO renderer runs on the executor thread with all shards quiescent;
/// background tasks only serialise already-captured data and touch files, never the keyspace.
/// </summary>
public sealed class PersistenceManager : IDisposable
{
    private readonly ServerState _state;
    private readonly object _status = new();
    private AofWriter? _aof;
    private AofManifest? _manifest;
    private long _olderIncrBytes;   // sizes of INCR files before the current one
    private long _baseBytes;        // size of the BASE file
    private long _sizeAfterRewrite; // aof_base_size in Redis terms: trigger point for auto-rewrite

    private Task? _bgsave;
    private Task? _rewrite;
    private long _lastSaveMs;
    private string _lastBgsaveStatus = "ok";
    private long _lastBgsaveMs = -1;
    private string _lastRewriteStatus = "ok";
    private long _lastRewriteMs = -1;
    private long _lastCapturePauseUs;
    private int _rewritesCompleted;
    private int _bgsavesCompleted;
    private string? _cachedRulesText;
    private SaveRule[] _cachedRules = [];

    public PersistenceManager(ServerState state)
    {
        _state = state;
        _lastSaveMs = state.NowMs;
        state.InfoProviders.Add(want => want("persistence") ? RenderInfo() : null);
        state.CronHooks.Add(Cron);
        state.ConfigChangedHooks.Add(OnConfigChanged);
    }

    private ServerConfig Config => _state.Config;

    private string SnapshotPath => Path.Combine(Config.Dir, Config.DbFilename);

    private string AofDir => Path.Combine(Config.Dir, Config.AppendDirName);

    public bool AofEnabled => _aof is not null;

    public bool BackgroundSaveInProgress => _bgsave is { IsCompleted: false };

    public bool RewriteInProgress => _rewrite is { IsCompleted: false };

    public long LastSaveUnixSeconds => Interlocked.Read(ref _lastSaveMs) / 1000;

    /// <summary>Set by SHUTDOWN NOSAVE / SAVE to override the save-rules default at shutdown.</summary>
    public bool? ShutdownSaveOverride { get; set; }

    public string? LastLoadSummary { get; private set; }

    /// <summary>Redis refuses writes when persistence is known to be failing (stop-writes-on-bgsave-error).</summary>
    public string? WriteBlockedError
    {
        get
        {
            if (_aof?.LastError is { } aofErr) return $"MISCONF Errors writing to the AOF file: {aofErr}";
            lock (_status)
            {
                if (_lastBgsaveStatus != "ok" && Config.SaveRules.Length > 0)
                {
                    return "MISCONF Redis is configured to save RDB snapshots, but it's currently unable to persist to disk. Commands that may modify the data set are disabled.";
                }
            }

            return null;
        }
    }

    private IReadOnlyList<Shard> Shards => _state.Executor.Shards;

    private Database Resolve(int db, byte[] key) => _state.Executor.ShardFor(key).Databases[db];

    // ---------------------------------------------------------------- loading

    /// <summary>Startup: load the AOF if enabled (it is the more complete log), else the snapshot.</summary>
    public void Load()
    {
        var sw = Stopwatch.StartNew();
        long keys = 0;
        string source = "none";
        if (Config.AppendOnly)
        {
            Directory.CreateDirectory(AofDir);
            var manifestPath = Path.Combine(AofDir, AofManifest.ManifestName(Config.AppendFilename));
            if (File.Exists(manifestPath))
            {
                _manifest = AofManifest.Parse(File.ReadAllText(manifestPath));
                LoadAof(_manifest);
                source = "aof";
                OpenWriterAfterLoad();
            }
            else
            {
                if (File.Exists(SnapshotPath)) { LoadSnapshot(); source = "snapshot"; }
                // No AOF yet: write a BASE from whatever we have so the AOF alone is complete.
                StartRewrite(synchronous: true);
            }
        }
        else if (File.Exists(SnapshotPath))
        {
            LoadSnapshot();
            source = "snapshot";
        }

        foreach (var shard in Shards)
        {
            foreach (var db in shard.Databases) keys += db.Count;
        }

        LastLoadSummary = $"loaded {keys} keys from {source} in {sw.ElapsedMilliseconds} ms";
        _state.ResetDirty();
    }

    private void LoadSnapshot()
    {
        using var fs = new FileStream(SnapshotPath, FileMode.Open, FileAccess.Read, FileShare.Read, 1, FileOptions.SequentialScan);
        SnapshotReader.Load(fs, Resolve, _state.NowMs);
    }

    private void LoadAof(AofManifest m)
    {
        if (m.Base is { } b)
        {
            var path = Path.Combine(AofDir, b.Name);
            using var fs = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read, 1, FileOptions.SequentialScan);
            SnapshotReader.Load(fs, Resolve, _state.NowMs);
            _baseBytes = fs.Length;
        }

        var loader = new ClientSession("aof-loader") { Authenticated = true, IsPrimaryLink = true };
        for (int i = 0; i < m.Incrs.Count; i++)
        {
            var path = Path.Combine(AofDir, m.Incrs[i].Name);
            if (!File.Exists(path)) throw new AofFormatException($"manifest lists missing file {m.Incrs[i].Name}");
            bool last = i == m.Incrs.Count - 1;
            var r = AofLoader.Replay(path, loader, ExecuteLoaded, allowTruncatedTail: last && Config.AofLoadTruncated);
            if (r.Truncated)
            {
                Console.Error.WriteLine($"!!! AOF {m.Incrs[i].Name} ends with an incomplete command; truncating to {r.ValidBytes} bytes (aof-load-truncated yes)");
                using var h = File.OpenHandle(path, FileMode.Open, FileAccess.Write);
                RandomAccess.SetLength(h, r.ValidBytes);
            }

            if (!last) _olderIncrBytes += new FileInfo(path).Length;
        }

        _sizeAfterRewrite = _baseBytes;
    }

    private void ExecuteLoaded(ClientSession client, ReadOnlySpan<ReadOnlyMemory<byte>> args)
    {
        // Every shard is paused while loading: route each command to the shard(s) owning its keys.
        _state.Executor.ExecuteInline(client, args, _state.NowMs);
    }

    private void OpenWriterAfterLoad()
    {
        var m = _manifest!;
        if (m.Incrs.Count == 0)
        {
            var incr = new AofManifest.FileEntry(AofManifest.IncrName(Config.AppendFilename, 1), 1, 'i');
            m.Incrs.Add(incr);
            OpenWriter(incr.Name);
            m.Save(AofDir, Config.AppendFilename);
        }
        else
        {
            OpenWriter(m.Incrs[^1].Name);
        }
    }

    private void OpenWriter(string incrName)
    {
        _aof = new AofWriter(Path.Combine(AofDir, incrName), () => Config.AppendFsync);
        _state.AofPropagator = _aof;
    }

    // ---------------------------------------------------------------- snapshots

    private SnapshotCapture Capture()
    {
        long start = Stopwatch.GetTimestamp();
        var cap = SnapshotCapture.Take(Shards, Config.Databases, _state.NowMs);
        Interlocked.Exchange(ref _lastCapturePauseUs, (long)Stopwatch.GetElapsedTime(start).TotalMicroseconds);
        return cap;
    }

    /// <summary>SAVE: synchronous, blocks every client (as in Redis). Throws on I/O failure.</summary>
    public void Save()
    {
        long dirty = _state.Dirty;
        var cap = Capture();
        WriteSnapshot(cap);
        _state.AddDirty(-dirty);
        Interlocked.Exchange(ref _lastSaveMs, cap.CapturedAtMs);
        lock (_status) _lastBgsaveStatus = "ok";
    }

    private void WriteSnapshot(SnapshotCapture cap)
    {
        Directory.CreateDirectory(Config.Dir);
        DurableFile.WriteAtomic(SnapshotPath, s => SnapshotWriter.Write(s, cap, _state.Version));
    }

    /// <summary>BGSAVE: capture now (short pause), serialise on a background thread. Returns an error or null.</summary>
    public string? BackgroundSave()
    {
        if (BackgroundSaveInProgress) return "ERR Background save already in progress";
        long dirty = _state.Dirty;
        var cap = Capture();
        _bgsave = Task.Run(() =>
        {
            var sw = Stopwatch.StartNew();
            try
            {
                WriteSnapshot(cap);
                _state.AddDirty(-dirty); // changes made after the capture still count
                Interlocked.Exchange(ref _lastSaveMs, cap.CapturedAtMs);
                lock (_status) _lastBgsaveStatus = "ok";
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                Console.Error.WriteLine($"Background saving error: {ex.Message}");
                lock (_status) _lastBgsaveStatus = "err";
            }
            finally
            {
                lock (_status)
                {
                    _lastBgsaveMs = sw.ElapsedMilliseconds;
                    _bgsavesCompleted++;
                }
            }
        });
        return null;
    }

    // ---------------------------------------------------------------- AOF rewrite

    /// <summary>BGREWRITEAOF. Returns an error or null.</summary>
    public string? BackgroundRewrite()
    {
        if (RewriteInProgress) return "ERR Background append only file rewriting already in progress";
        if (_aof is null) return "ERR AOF is disabled: enable it with CONFIG SET appendonly yes";
        StartRewrite(synchronous: false);
        return null;
    }

    /// <summary>
    /// The multi-part rewrite. On the executor: switch appends to a fresh INCR file and capture the
    /// dataset (everything before the switch is in the capture, everything after is in the new INCR).
    /// In the background: write the capture as the new BASE, then atomically publish a manifest that
    /// is just { new BASE, new INCR } and delete the old files. No rewrite buffer, no data copied twice.
    /// </summary>
    private void StartRewrite(bool synchronous)
    {
        Directory.CreateDirectory(AofDir);
        bool wasEnabled = _aof is not null;
        var previous = _manifest ?? TryReadManifest();
        long baseSeq = (previous?.Base?.Seq ?? 0) + 1;
        long incrSeq = (previous?.LastIncrSeq ?? 0) + 1;
        var newBase = new AofManifest.FileEntry(AofManifest.BaseName(Config.AppendFilename, baseSeq), baseSeq, 'b');
        var newIncr = new AofManifest.FileEntry(AofManifest.IncrName(Config.AppendFilename, incrSeq), incrSeq, 'i');

        if (wasEnabled)
        {
            long oldIncrSize = _aof!.Size;
            _aof.SwitchTo(Path.Combine(AofDir, newIncr.Name));
            lock (_status) _olderIncrBytes += oldIncrSize; // still on disk until the rewrite completes
            // Crash safety while the BASE is being written: old BASE + old INCRs + new INCR is complete.
            var interim = previous!.Clone();
            interim.Incrs.Add(newIncr);
            interim.Save(AofDir, Config.AppendFilename);
            _manifest = interim;
        }
        else
        {
            // Turning AOF on: the new INCR alone is useless without the BASE, so the manifest is only
            // published once the BASE is complete.
            OpenWriter(newIncr.Name);
        }

        var cap = Capture();
        var final = new AofManifest { Base = newBase };
        final.Incrs.Add(newIncr);

        void Complete()
        {
            var sw = Stopwatch.StartNew();
            try
            {
                long baseSize = 0;
                DurableFile.WriteAtomic(Path.Combine(AofDir, newBase.Name), s =>
                {
                    SnapshotWriter.Write(s, cap, _state.Version);
                    baseSize = s.Length;
                });
                final.Save(AofDir, Config.AppendFilename);
                lock (_status)
                {
                    _manifest = final;
                    _baseBytes = baseSize;
                    _olderIncrBytes = 0;
                    _sizeAfterRewrite = baseSize;
                    _lastRewriteStatus = "ok";
                }

                if (previous is not null) DeleteObsolete(previous, final);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                Console.Error.WriteLine($"AOF rewrite failed: {ex.Message}");
                lock (_status) _lastRewriteStatus = "err";
            }
            finally
            {
                lock (_status)
                {
                    _lastRewriteMs = sw.ElapsedMilliseconds;
                    if (!synchronous) _rewritesCompleted++;
                }
            }
        }

        if (synchronous) Complete();
        else _rewrite = Task.Run(Complete);
    }

    private AofManifest? TryReadManifest()
    {
        var path = Path.Combine(AofDir, AofManifest.ManifestName(Config.AppendFilename));
        return File.Exists(path) ? AofManifest.Parse(File.ReadAllText(path)) : null;
    }

    private void DeleteObsolete(AofManifest previous, AofManifest current)
    {
        var keep = new HashSet<string>(current.Incrs.Select(i => i.Name)) { current.Base!.Name };
        var old = previous.Incrs.Select(i => i.Name).Append(previous.Base?.Name).OfType<string>();
        foreach (var name in old.Where(n => !keep.Contains(n)))
        {
            try { File.Delete(Path.Combine(AofDir, name)); }
            catch (IOException ex) { Console.Error.WriteLine($"could not delete {name}: {ex.Message}"); }
        }
    }

    public long AofCurrentSize
    {
        get
        {
            lock (_status) return _baseBytes + _olderIncrBytes + (_aof?.Size ?? 0);
        }
    }

    // ---------------------------------------------------------------- cron, config, shutdown

    private void Cron(long nowMs)
    {
        if (!BackgroundSaveInProgress && Config.SaveRules.Length > 0)
        {
            if (!ReferenceEquals(_cachedRulesText, Config.SaveRules))
            {
                _cachedRules = SaveRule.Parse(Config.SaveRules);
                _cachedRulesText = Config.SaveRules;
            }

            long dirty = _state.Dirty;
            long elapsed = (nowMs - Interlocked.Read(ref _lastSaveMs)) / 1000;
            bool lastFailed;
            lock (_status) lastFailed = _lastBgsaveStatus != "ok";
            foreach (var rule in _cachedRules)
            {
                // After a failure, retry at most every 5 s (CONFIG_BGSAVE_RETRY_DELAY).
                if (dirty >= rule.Changes && dirty > 0 && elapsed >= rule.Seconds && (!lastFailed || elapsed >= 5))
                {
                    Console.WriteLine($"{rule.Changes} changes in {rule.Seconds} seconds. Saving...");
                    BackgroundSave();
                    break;
                }
            }
        }

        if (_aof is not null && !RewriteInProgress && Config.AutoAofRewritePercentage > 0)
        {
            long size = AofCurrentSize;
            long baseSize = Math.Max(1, Interlocked.Read(ref _sizeAfterRewrite));
            if (size >= Config.AutoAofRewriteMinSize && (size - baseSize) * 100 / baseSize >= Config.AutoAofRewritePercentage)
            {
                Console.WriteLine($"Starting automatic rewriting of AOF on {(size - baseSize) * 100 / baseSize}% growth");
                StartRewrite(synchronous: false);
            }
        }
    }

    private void OnConfigChanged()
    {
        if (Config.AppendOnly && _aof is null)
        {
            if (!RewriteInProgress) StartRewrite(synchronous: false);
        }
        else if (!Config.AppendOnly && _aof is not null)
        {
            _state.AofPropagator = null;
            _aof.Dispose();
            _aof = null;
        }
    }

    /// <summary>
    /// A replica just replaced its whole dataset with the primary's snapshot: the AOF no longer
    /// describes it, so start over with a rewrite (Redis restarts the AOF after a full sync too).
    /// </summary>
    public void OnDatasetReplaced()
    {
        _state.ResetDirty();
        if (_aof is not null && !RewriteInProgress) StartRewrite(synchronous: false);
    }

    /// <summary>Called once on shutdown (executor quiescent): finish background work, fsync, final save.</summary>
    public void Shutdown()
    {
        try { _bgsave?.Wait(TimeSpan.FromSeconds(60)); } catch (AggregateException) { }
        try { _rewrite?.Wait(TimeSpan.FromSeconds(60)); } catch (AggregateException) { }
        _aof?.Dispose();
        bool save = ShutdownSaveOverride ?? Config.SaveRules.Length > 0;
        if (save)
        {
            Console.WriteLine("Saving the final snapshot before exiting.");
            Save();
        }
    }

    /// <summary>Waits for background saves/rewrites (tests, DEBUG).</summary>
    public void WaitForBackgroundWork()
    {
        try { _bgsave?.Wait(); } catch (AggregateException) { }
        try { _rewrite?.Wait(); } catch (AggregateException) { }
    }

    public void Dispose() => _aof?.Dispose();

    private string RenderInfo()
    {
        var sb = new StringBuilder("# Persistence\r\n");
        void Line(string k, object v) => sb.Append(k).Append(':').Append(Convert.ToString(v, CultureInfo.InvariantCulture)).Append("\r\n");
        lock (_status)
        {
            Line("loading", 0);
            Line("rdb_changes_since_last_save", _state.Dirty);
            Line("rdb_bgsave_in_progress", BackgroundSaveInProgress ? 1 : 0);
            Line("rdb_last_save_time", LastSaveUnixSeconds);
            Line("rdb_last_bgsave_status", _lastBgsaveStatus);
            Line("rdb_last_bgsave_time_sec", _lastBgsaveMs < 0 ? -1 : _lastBgsaveMs / 1000);
            Line("rdb_saves", _bgsavesCompleted);
            Line("rdb_last_capture_pause_usec", Interlocked.Read(ref _lastCapturePauseUs));
            Line("aof_enabled", _aof is null ? 0 : 1);
            Line("aof_rewrite_in_progress", RewriteInProgress ? 1 : 0);
            Line("aof_rewrites", _rewritesCompleted);
            Line("aof_last_rewrite_time_sec", _lastRewriteMs < 0 ? -1 : _lastRewriteMs / 1000);
            Line("aof_last_bgrewrite_status", _lastRewriteStatus);
            Line("aof_last_write_status", _aof?.LastError is null ? "ok" : "err");
            if (_aof is not null)
            {
                Line("aof_current_size", _baseBytes + _olderIncrBytes + _aof.Size);
                Line("aof_base_size", _sizeAfterRewrite);
                Line("aof_fsyncs", _aof.FsyncCount);
            }
        }

        return sb.ToString();
    }
}
