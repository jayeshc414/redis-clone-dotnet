using System.Collections.Concurrent;
using RedisClone.Commands;

namespace RedisClone.Server;

/// <summary>Process-wide state shared by every executor thread. Everything here must be thread-safe.</summary>
public sealed class ServerState
{
    private long _totalConnections;
    private long _rejectedConnections;

    public ServerState(ServerConfig config, TimeProvider? time = null, CommandTable? commands = null)
    {
        Config = config;
        Time = time ?? TimeProvider.System;
        Commands = commands ?? CommandTable.CreateDefault();
        StartedAt = Time.GetUtcNow();
        RunId = Convert.ToHexStringLower(System.Security.Cryptography.RandomNumberGenerator.GetBytes(20));
    }

    public ServerConfig Config { get; }

    /// <summary>Injectable clock: tests swap in a fake one to make expiry deterministic.</summary>
    public TimeProvider Time { get; }

    public CommandTable Commands { get; }

    public DateTimeOffset StartedAt { get; }

    public string RunId { get; }

    public string Version => "7.2.4";

    public ConcurrentDictionary<long, ClientSession> Clients { get; } = new();

    public long TotalConnections => Interlocked.Read(ref _totalConnections);

    public long RejectedConnections => Interlocked.Read(ref _rejectedConnections);

    /// <summary>The executor, set once the server is constructed.</summary>
    public ICommandExecutor Executor { get; set; } = null!;

    /// <summary>Hooks invoked from the first executor's periodic tick (persistence, replication).</summary>
    public List<Action<long>> CronHooks { get; } = [];

    /// <summary>
    /// Hook that receives every executed write command: the AOF, the replication stream, or both. EXEC
    /// swaps it temporarily to wrap a transaction in MULTI/EXEC.
    /// </summary>
    public ICommandPropagator? Propagator { get; set; }

    private ICommandPropagator? _aofPropagator;
    private ICommandPropagator? _replicationPropagator;

    /// <summary>The AOF writer when appendonly is on. Setting it recomposes <see cref="Propagator"/>.</summary>
    public ICommandPropagator? AofPropagator
    {
        get => _aofPropagator;
        set { _aofPropagator = value; RebuildPropagator(); }
    }

    /// <summary>The replication feed once a replica has attached. Setting it recomposes <see cref="Propagator"/>.</summary>
    public ICommandPropagator? ReplicationPropagator
    {
        get => _replicationPropagator;
        set { _replicationPropagator = value; RebuildPropagator(); }
    }

    // One target is the common case: call it directly instead of through a fan-out wrapper.
    private void RebuildPropagator() => Propagator = (_aofPropagator, _replicationPropagator) switch
    {
        (null, null) => null,
        ({ } a, null) => a,
        (null, { } r) => r,
        ({ } a, { } r) => new CompositePropagator(a, r),
    };

    /// <summary>Primary/replica replication; null in the unit-test harness.</summary>
    public Replication.ReplicationManager? Replication { get; set; }

    /// <summary>True while this server follows a primary (REPLICAOF host port).</summary>
    public bool IsReplica => Config.ReplicaOf is not null;

    /// <summary>Cleanup run when a client disconnects (unsubscribe, unwatch).</summary>
    public List<Func<ClientSession, Task>> DisconnectHooks { get; } = [];

    /// <summary>Extra INFO sections contributed by subsystems; the argument says whether a section is wanted.</summary>
    public List<Func<Func<string, bool>, string?>> InfoProviders { get; } = [];

    /// <summary>Renders "# Replication" for INFO; null means a plain primary with no replicas.</summary>
    public Func<string>? ReplicationInfo { get; set; }

    /// <summary>Run after CONFIG SET succeeds (e.g. toggling appendonly at runtime).</summary>
    public List<Action> ConfigChangedHooks { get; } = [];

    /// <summary>Channel registry for pub/sub.</summary>
    public PubSubHub PubSub { get; } = new();

    /// <summary>Blocked-client accounting and the hand-off of served ones back to their connections.</summary>
    public UnblockQueue Unblocks { get; } = new();

    private long _dirty;

    /// <summary>Writes since the last successful snapshot (Redis' server.dirty); drives the save rules.</summary>
    public long Dirty => Interlocked.Read(ref _dirty);

    public void AddDirty(long n) => Interlocked.Add(ref _dirty, n);

    public void ResetDirty() => Interlocked.Exchange(ref _dirty, 0);

    /// <summary>Snapshots and AOF; null when running without a server (unit-test harness).</summary>
    public Persistence.PersistenceManager? Persistence { get; set; }

    /// <summary>Asks the hosting server to shut down (SHUTDOWN command).</summary>
    public Action? RequestShutdown { get; set; }

    public long NowMs => Time.GetUtcNow().ToUnixTimeMilliseconds();

    public void OnClientConnected(ClientSession client)
    {
        Interlocked.Increment(ref _totalConnections);
        Clients[client.Id] = client;
        client.Authenticated = Config.RequirePass is null;
    }

    public void OnClientRejected() => Interlocked.Increment(ref _rejectedConnections);

    public void OnClientDisconnected(ClientSession client) => Clients.TryRemove(client.Id, out _);
}

/// <summary>Receives write commands after they execute, in execution order.</summary>
public interface ICommandPropagator
{
    void Propagate(int db, ReadOnlySpan<ReadOnlyMemory<byte>> args);

    /// <summary>End of an executed batch, before its replies are sent (AOF write + fsync point).</summary>
    void FlushBatch() { }

    /// <summary>True when ending a turn is expensive (an fsync), so the executor should batch many
    /// clients into one turn (group commit) at the cost of holding their replies a little longer.</summary>
    bool WantsGroupCommit => false;
}

/// <summary>AOF first, then replicas: same order as Redis' propagateNow (AOF, then replication).</summary>
public sealed class CompositePropagator(ICommandPropagator first, ICommandPropagator second) : ICommandPropagator
{
    public void Propagate(int db, ReadOnlySpan<ReadOnlyMemory<byte>> args)
    {
        first.Propagate(db, args);
        second.Propagate(db, args);
    }

    public void FlushBatch()
    {
        first.FlushBatch();
        second.FlushBatch();
    }

    public bool WantsGroupCommit => first.WantsGroupCommit || second.WantsGroupCommit;
}
