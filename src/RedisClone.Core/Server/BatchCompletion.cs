using System.Threading.Tasks.Sources;

namespace RedisClone.Server;

/// <summary>
/// A reusable, allocation-free awaitable that the executor thread completes when a client's batch has
/// run. One per connection; a connection has at most one batch in flight, so reuse is safe.
/// <para>
/// <c>RunContinuationsAsynchronously = true</c> matters: without it the connection's continuation
/// (copying output, flushing the socket, parsing the next batch) would run inline on the executor
/// thread and stall every other client.
/// </para>
/// </summary>
public sealed class BatchCompletion : IValueTaskSource
{
    private ManualResetValueTaskSourceCore<bool> _core = new() { RunContinuationsAsynchronously = true };

    public ValueTask WaitAsync() => new(this, _core.Version);

    public void Complete() => _core.SetResult(true);

    public void Fail(Exception error) => _core.SetException(error);

    void IValueTaskSource.GetResult(short token)
    {
        try
        {
            _core.GetResult(token);
        }
        finally
        {
            _core.Reset();
        }
    }

    ValueTaskSourceStatus IValueTaskSource.GetStatus(short token) => _core.GetStatus(token);

    void IValueTaskSource.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
        _core.OnCompleted(continuation, state, token, flags);
}
