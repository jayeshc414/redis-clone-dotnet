using System.Collections.Concurrent;
using RedisClone.Protocol;

namespace RedisClone.Server;

/// <summary>
/// The thread that owns one <see cref="Shard"/>: a queue of work, a periodic cron, and group commit.
/// No locks around data structures: only this thread touches the shard, except while it is parked at
/// a <see cref="ShardBarrier"/>, when a coordinator thread may (the barrier's handshake provides the
/// memory fences).
/// </summary>
public sealed class ShardWorker : IDisposable
{
    private const int MaxGroup = 256;

    private readonly ServerState _server;
    private readonly ConcurrentQueue<WorkItem> _queue = new();
    private readonly ManualResetEventSlim _signal = new(false, spinCount: 50);
    private readonly Thread _thread;
    private readonly bool _runServerCron;
    private readonly List<ClientSession> _completed = new(MaxGroup);
    private readonly List<(ClientSession Client, Exception Error)> _failed = [];
    private volatile bool _stopping;

    public ShardWorker(ServerState server, Shard shard, bool runServerCron)
    {
        _server = server;
        Shard = shard;
        _runServerCron = runServerCron;
        _thread = new Thread(Run) { IsBackground = true, Name = $"redis-shard-{shard.Index}" };
    }

    public Shard Shard { get; }

    public void Start() => _thread.Start();

    public void EnqueueBatch(ClientSession client, RequestBatch batch, int start, int count) =>
        Enqueue(new WorkItem(WorkKind.Batch, client, batch, start, count, null, null, null));

    /// <summary>Executes the listed commands of <paramref name="batch"/> as <paramref name="proxy"/>, recording reply ends.</summary>
    public void EnqueueScattered(ClientSession proxy, RequestBatch batch, ScatterPart part) =>
        Enqueue(new WorkItem(WorkKind.Scattered, proxy, batch, 0, 0, null, null, null, part));

    /// <summary>Runs <paramref name="action"/> on this worker's thread.</summary>
    public void EnqueueAction(Action action, TaskCompletionSource done) =>
        Enqueue(new WorkItem(WorkKind.Action, null, null, 0, 0, action, done, null));

    /// <summary>Parks this worker at <paramref name="barrier"/> until the coordinator releases it.</summary>
    public void EnqueueBarrier(ShardBarrier barrier) =>
        Enqueue(new WorkItem(WorkKind.Barrier, null, null, 0, 0, null, null, barrier));

    private void Enqueue(in WorkItem item)
    {
        _queue.Enqueue(item);
        _signal.Set();
    }

    private void Run()
    {
        Shard.OwnerThreadId = Environment.CurrentManagedThreadId;
        long cronInterval = 1000 / _server.Config.Hz;
        long nextCron = Environment.TickCount64 + cronInterval;

        while (!_stopping)
        {
            // One "turn": execute up to MaxGroup queued batches, then a single AOF write/fsync for all of
            // them (group commit), then release their replies.
            int executed = 0;
            while (executed < MaxGroup && _queue.TryDequeue(out var item))
            {
                switch (item.Kind)
                {
                    case WorkKind.Scattered:
                        ProcessScattered(item);
                        executed++;
                        if (_server.Propagator is not { WantsGroupCommit: true }) EndTurn();
                        break;
                    case WorkKind.Batch:
                        Process(item);
                        executed++;
                        // Without an fsync to amortise, releasing each reply immediately pipelines better.
                        if (_server.Propagator is not { WantsGroupCommit: true }) EndTurn();
                        break;
                    case WorkKind.Action:
                        EndTurn(); // exclusive actions (save, shutdown) see every earlier write flushed
                        RunAction(item);
                        break;
                    case WorkKind.Barrier:
                        EndTurn();
                        item.Barrier!.ArriveAndWait();
                        break;
                }

                if (Environment.TickCount64 >= nextCron) break; // never starve the cron under load
            }

            EndTurn();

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

    private static void RunAction(in WorkItem item)
    {
        try
        {
            item.Action!();
            item.Done!.TrySetResult();
        }
        catch (Exception ex)
        {
            item.Done!.TrySetException(ex);
        }
    }

    private void Process(in WorkItem item)
    {
        try
        {
            Shard.ExecuteBatch(item.Client!, item.Batch!, item.Start, item.Count, endTurn: false);
            _completed.Add(item.Client!);
        }
        catch (Exception ex)
        {
            // A bug in one command must not kill the shard thread (and with it the whole server).
            _failed.Add((item.Client!, ex));
        }
    }

    private void ProcessScattered(in WorkItem item)
    {
        var proxy = item.Client!;
        var part = item.Part!;
        try
        {
            long now = _server.NowMs;
            lock (proxy.OutputLock)
            {
                for (int i = 0; i < part.Count; i++)
                {
                    Shard.Execute(proxy, item.Batch![part.Indexes[i]], now);
                    part.ReplyEnds[i] = proxy.Output.WrittenCount;
                }
            }

            _completed.Add(proxy);
        }
        catch (Exception ex)
        {
            _failed.Add((proxy, ex));
        }
    }

    private void EndTurn()
    {
        if (_completed.Count == 0 && _failed.Count == 0) return;
        try
        {
            Shard.EndTurn();
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine($"end of turn failed: {ex}");
        }

        foreach (var c in _completed) c.Completion.Complete();
        foreach (var (c, ex) in _failed) c.Completion.Fail(ex);
        _completed.Clear();
        _failed.Clear();
    }

    private void RunCron()
    {
        try
        {
            Shard.Cron();
            if (_runServerCron)
            {
                long now = _server.NowMs;
                foreach (var hook in _server.CronHooks) hook(now);
            }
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

    private enum WorkKind : byte { Batch, Scattered, Action, Barrier }

    private readonly record struct WorkItem(
        WorkKind Kind, ClientSession? Client, RequestBatch? Batch, int Start, int Count,
        Action? Action, TaskCompletionSource? Done, ShardBarrier? Barrier, ScatterPart? Part = null);
}

/// <summary>
/// Pauses a set of shard workers so a coordinator can touch several shards at once. Workers arrive,
/// signal, and block until <see cref="Release"/>; the coordinator awaits <see cref="AllArrived"/>.
/// </summary>
public sealed class ShardBarrier
{
    private readonly TaskCompletionSource _arrived = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly ManualResetEventSlim _released = new(false, spinCount: 0);
    private int _remaining;

    public ShardBarrier(int parties) => _remaining = parties;

    public Task AllArrived => _arrived.Task;

    internal void ArriveAndWait()
    {
        if (Interlocked.Decrement(ref _remaining) == 0) _arrived.TrySetResult();
        _released.Wait();
    }

    public void Release() => _released.Set();
}

/// <summary>One shard's share of a relaxed-ordering pipeline: command indexes and where each reply ends.</summary>
public sealed class ScatterPart
{
    public int[] Indexes { get; private set; } = new int[16];
    public int[] ReplyEnds { get; private set; } = new int[16];
    public int Count { get; private set; }

    public void Add(int index)
    {
        if (Count == Indexes.Length)
        {
            Indexes = [.. Indexes, .. new int[Count]];
            ReplyEnds = new int[Indexes.Length];
        }

        Indexes[Count++] = index;
    }

    public void Clear() => Count = 0;
}
