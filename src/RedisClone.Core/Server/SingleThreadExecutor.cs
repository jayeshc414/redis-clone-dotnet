using System.Collections.Concurrent;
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
    private readonly ServerState _server;
    private readonly Shard _shard;
    private readonly ConcurrentQueue<WorkItem> _queue = new();
    private readonly ManualResetEventSlim _signal = new(false, spinCount: 50);
    private readonly Thread _thread;
    private volatile bool _stopping;

    public SingleThreadExecutor(ServerState server)
    {
        _server = server;
        _shard = new Shard(server, 0);
        Shards = [_shard];
        _thread = new Thread(Run) { IsBackground = true, Name = "redis-executor" };
    }

    public IReadOnlyList<Shard> Shards { get; }

    public void Start() => _thread.Start();

    public ValueTask ExecuteAsync(ClientSession client, RequestBatch batch)
    {
        var wait = client.Completion.WaitAsync();
        Enqueue(new WorkItem(client, batch, null, null));
        return wait;
    }

    public Task RunExclusiveAsync(Action action)
    {
        var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Enqueue(new WorkItem(null, null, action, tcs));
        return tcs.Task;
    }

    private void Enqueue(WorkItem item)
    {
        _queue.Enqueue(item);
        _signal.Set();
    }

    private void Run()
    {
        _shard.OwnerThreadId = Environment.CurrentManagedThreadId;
        long cronInterval = 1000 / _server.Config.Hz;
        long nextCron = Environment.TickCount64 + cronInterval;

        while (!_stopping)
        {
            // Drain everything that is queued before sleeping.
            while (_queue.TryDequeue(out var item))
            {
                Process(item);
                if (Environment.TickCount64 >= nextCron) break; // never starve the cron under load
            }

            long now = Environment.TickCount64;
            if (now >= nextCron)
            {
                RunCron();
                cronInterval = 1000 / _server.Config.Hz;
                nextCron = now + cronInterval;
            }

            if (_queue.IsEmpty)
            {
                // Reset, then re-check, then wait: a producer that enqueued between the check and the
                // reset will have called Set() after our Reset, so no wake-up is lost.
                _signal.Reset();
                if (_queue.IsEmpty && !_stopping)
                {
                    _signal.Wait((int)Math.Max(1, nextCron - Environment.TickCount64));
                }
            }
        }
    }

    private void Process(in WorkItem item)
    {
        if (item.Action is not null)
        {
            try
            {
                item.Action();
                item.Done!.TrySetResult();
            }
            catch (Exception ex)
            {
                item.Done!.TrySetException(ex);
            }

            return;
        }

        try
        {
            _shard.ExecuteBatch(item.Client!, item.Batch!);
            item.Client!.Completion.Complete();
        }
        catch (Exception ex)
        {
            // A bug in one command must not kill the executor thread (and with it the whole server).
            item.Client!.Completion.Fail(ex);
        }
    }

    private void RunCron()
    {
        try
        {
            _shard.Cron();
            long now = _server.NowMs;
            foreach (var hook in _server.CronHooks) hook(now);
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine($"cron failed: {ex}");
        }
    }

    public void Dispose()
    {
        _stopping = true;
        _signal.Set();
        if (_thread.IsAlive) _thread.Join(TimeSpan.FromSeconds(5));
        _signal.Dispose();
    }

    private readonly record struct WorkItem(ClientSession? Client, RequestBatch? Batch, Action? Action, TaskCompletionSource? Done);
}
