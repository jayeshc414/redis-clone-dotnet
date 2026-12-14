using RedisClone.Protocol;

namespace RedisClone.Server;

/// <summary>
/// The Redis concurrency model: socket I/O and parsing happen on thread-pool threads (one async loop
/// per connection), but every command runs on <b>one dedicated thread</b> that owns the keyspace.
/// No locks around data structures, no torn reads, and MULTI/EXEC isolation for free; the price is that
/// command execution uses one core.
/// <para>
/// Hand-off cost is paid once per <i>batch</i> (all commands parsed from one socket read), not once per
/// command, so pipelining clients amortise the cross-thread queueing.
/// </para>
/// </summary>
public sealed class SingleThreadExecutor : ICommandExecutor
{
    private readonly ShardWorker _worker;

    public SingleThreadExecutor(ServerState server)
    {
        var shard = new Shard(server, 0);
        Shards = [shard];
        _worker = new ShardWorker(server, shard, runServerCron: true);
    }

    public IReadOnlyList<Shard> Shards { get; }

    public Shard ShardFor(ReadOnlySpan<byte> key) => Shards[0];

    public void Start() => _worker.Start();

    public ValueTask ExecuteAsync(ClientSession client, RequestBatch batch)
    {
        var wait = client.Completion.WaitAsync();
        _worker.EnqueueBatch(client, batch, 0, batch.Count);
        return wait;
    }

    public void ExecuteInline(ClientSession client, ReadOnlySpan<ReadOnlyMemory<byte>> args, long now) =>
        Shards[0].Execute(client, args, now);

    public Task RunExclusiveAsync(Action action)
    {
        var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _worker.EnqueueAction(action, tcs);
        return tcs.Task;
    }

    public void Dispose() => _worker.Dispose();
}
