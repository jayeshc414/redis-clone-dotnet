using RedisClone.Protocol;

namespace RedisClone.Server;

/// <summary>Runs client command batches according to the configured concurrency model.</summary>
public interface ICommandExecutor : IDisposable
{
    IReadOnlyList<Shard> Shards { get; }

    void Start();

    /// <summary>The shard that owns <paramref name="key"/>.</summary>
    Shard ShardFor(ReadOnlySpan<byte> key);

    /// <summary>Executes every command in the batch, writing replies to the client's output buffer.</summary>
    ValueTask ExecuteAsync(ClientSession client, RequestBatch batch);

    /// <summary>Runs <paramref name="action"/> with every shard quiescent (no command executing anywhere).</summary>
    Task RunExclusiveAsync(Action action);
}
