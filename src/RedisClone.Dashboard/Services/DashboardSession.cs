using System.Diagnostics;
using Microsoft.Extensions.Options;

namespace RedisClone.Dashboard.Services;

/// <summary>One sample on the throughput chart.</summary>
public readonly record struct ThroughputPoint(DateTimeOffset At, double OpsPerSec);

/// <summary>Round-trip latency percentiles in milliseconds over the chart window.</summary>
public readonly record struct LatencySummary(double P50, double P99, double Max, int Samples);

/// <summary>
/// Per-browser-tab state (a scoped service lives as long as the Blazor circuit): which server is
/// selected, how often to poll it, and the rolling history the Overview charts draw. Every page
/// reads from here and listens to <see cref="Changed"/>, so one poll feeds all of them.
/// </summary>
public sealed class DashboardSession : IAsyncDisposable
{
    /// <summary>How much history the throughput chart and latency percentiles cover.</summary>
    public static readonly TimeSpan Window = TimeSpan.FromSeconds(60);

    /// <summary>Choices offered by the refresh control, in seconds (0 = paused).</summary>
    public static readonly int[] RefreshChoices = [0, 1, 2, 5, 10];

    /// <summary>PINGs timed per poll for the latency bars.</summary>
    public const int PingsPerPoll = 3;

    private readonly IRedisConnector _connector;
    private readonly TimeProvider _time;
    private readonly List<string> _servers;
    private readonly List<ThroughputPoint> _throughput = [];
    private readonly List<(DateTimeOffset At, double Ms)> _latency = [];
    private readonly SemaphoreSlim _pollGate = new(1, 1);
    private CancellationTokenSource? _loop;
    private (DateTimeOffset At, long Total)? _lastTotal;
    private int _generation;

    public DashboardSession(IRedisConnector connector, IOptions<DashboardOptions> options, TimeProvider? time = null)
    {
        _connector = connector;
        _time = time ?? TimeProvider.System;
        _servers = [];
        foreach (var s in options.Value.Servers) AddServerInternal(s);
        if (_servers.Count == 0) _servers.Add("localhost:6379");
        Endpoint = _servers[0];
        RefreshSeconds = options.Value.RefreshSeconds;
    }

    /// <summary>Raised after every poll, server switch or setting change. May fire off the UI thread.</summary>
    public event Action? Changed;

    public IReadOnlyList<string> Servers => _servers;
    public string Endpoint { get; private set; }
    public int RefreshSeconds { get; private set; }
    public InfoSnapshot Info { get; private set; } = InfoSnapshot.Empty;
    public string? Error { get; private set; }
    public bool Connected { get; private set; }
    public DateTimeOffset? LastRefresh { get; private set; }
    public double OpsPerSec { get; private set; }
    public IReadOnlyList<ThroughputPoint> Throughput
    {
        get
        {
            lock (_throughput) return [.. _throughput];
        }
    }

    public LatencySummary Latency
    {
        get
        {
            double[] sorted;
            lock (_latency) sorted = [.. _latency.Select(l => l.Ms).Order()];
            if (sorted.Length == 0) return default;
            return new LatencySummary(Percentile(sorted, 0.50), Percentile(sorted, 0.99), sorted[^1], sorted.Length);
        }
    }

    /// <summary>Nearest-rank percentile of an ascending array.</summary>
    public static double Percentile(double[] sorted, double p)
    {
        if (sorted.Length == 0) return 0;
        int rank = (int)Math.Ceiling(p * sorted.Length);
        return sorted[Math.Clamp(rank - 1, 0, sorted.Length - 1)];
    }

    /// <summary>The shared connection to the selected server.</summary>
    public Task<IRedisClient> GetClientAsync(CancellationToken ct = default) => _connector.GetSharedAsync(Endpoint, ct);

    /// <summary>A private connection to the selected server (the caller disposes it).</summary>
    public Task<IRedisClient> OpenClientAsync(CancellationToken ct = default) => _connector.OpenAsync(Endpoint, ct);

    /// <summary>Connection to any endpoint, used by the Replication page to reach replicas.</summary>
    public Task<IRedisClient> GetClientAsync(string endpoint, CancellationToken ct = default) => _connector.GetSharedAsync(endpoint, ct);

    /// <summary>Adds a server to the picker. Returns its normalized form, or null when the address is invalid.</summary>
    public string? AddServer(string endpoint)
    {
        var added = AddServerInternal(endpoint);
        if (added is not null) Notify();
        return added;
    }

    private string? AddServerInternal(string endpoint)
    {
        if (!Endpoints.TryNormalize(endpoint, out var normalized)) return null;
        if (!_servers.Contains(normalized, StringComparer.OrdinalIgnoreCase)) _servers.Add(normalized);
        return normalized;
    }

    /// <summary>Switches to another server: clears the history and polls it at once.</summary>
    public async Task SelectServerAsync(string endpoint)
    {
        var normalized = AddServerInternal(endpoint);
        if (normalized is null || string.Equals(normalized, Endpoint, StringComparison.OrdinalIgnoreCase)) return;
        Interlocked.Increment(ref _generation);
        Endpoint = normalized;
        Info = InfoSnapshot.Empty;
        Error = null;
        Connected = false;
        OpsPerSec = 0;
        _lastTotal = null;
        lock (_throughput) _throughput.Clear();
        lock (_latency) _latency.Clear();
        Notify();
        await RefreshAsync();
    }

    public void SetRefresh(int seconds)
    {
        RefreshSeconds = Math.Max(0, seconds);
        if (_loop is not null) Start();
        Notify();
    }

    /// <summary>Starts (or restarts) background polling at the current interval.</summary>
    public void Start()
    {
        _loop?.Cancel();
        _loop?.Dispose();
        _loop = new CancellationTokenSource();
        if (RefreshSeconds > 0) _ = RunAsync(TimeSpan.FromSeconds(RefreshSeconds), _loop.Token);
    }

    private async Task RunAsync(TimeSpan period, CancellationToken ct)
    {
        using var timer = new PeriodicTimer(period, _time);
        try
        {
            do
            {
                await RefreshAsync(ct);
            }
            while (await timer.WaitForNextTickAsync(ct));
        }
        catch (OperationCanceledException)
        {
        }
    }

    /// <summary>Polls INFO and times a few PINGs. Never throws: failures land in <see cref="Error"/>.</summary>
    public async Task RefreshAsync(CancellationToken ct = default)
    {
        if (!await _pollGate.WaitAsync(0, ct)) return; // a poll is already running
        int generation = Volatile.Read(ref _generation);
        try
        {
            var client = await GetClientAsync(ct);
            var reply = await client.ExecuteAsync(["INFO", "everything"], ct);
            if (reply.Type is Protocol.RespPrefix.Error) reply = await client.ExecuteAsync(["INFO"], ct);
            var info = InfoSnapshot.Parse(reply.AsString());

            var rtts = new double[PingsPerPoll];
            for (int i = 0; i < rtts.Length; i++)
            {
                long start = Stopwatch.GetTimestamp();
                await client.ExecuteAsync(["PING"], ct);
                rtts[i] = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
            }

            if (generation != Volatile.Read(ref _generation)) return; // the user switched servers meanwhile
            Record(info, rtts);
            Error = null;
            Connected = true;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            return;
        }
        catch (Exception ex)
        {
            if (generation != Volatile.Read(ref _generation)) return;
            Error = ex.Message;
            Connected = false;
        }
        finally
        {
            _pollGate.Release();
        }

        LastRefresh = _time.GetUtcNow();
        Notify();
    }

    private void Record(InfoSnapshot info, double[] rtts)
    {
        var now = _time.GetUtcNow();
        long total = info.TotalCommands;
        double ops = info.OpsPerSec;
        // Rate from the command counter is exact over the poll interval; the server's
        // instantaneous_ops_per_sec is a sampled estimate, used for the first point only.
        if (_lastTotal is { } last && total >= last.Total && now > last.At)
            ops = (total - last.Total) / (now - last.At).TotalSeconds;
        _lastTotal = (now, total);
        Info = info;
        OpsPerSec = ops;

        var cutoff = now - Window;
        lock (_throughput)
        {
            _throughput.Add(new ThroughputPoint(now, ops));
            _throughput.RemoveAll(p => p.At < cutoff);
        }

        lock (_latency)
        {
            foreach (var r in rtts) _latency.Add((now, r));
            _latency.RemoveAll(l => l.At < cutoff);
        }
    }

    public void Notify() => Changed?.Invoke();

    public ValueTask DisposeAsync()
    {
        _loop?.Cancel();
        _loop?.Dispose();
        _loop = null;
        return ValueTask.CompletedTask;
    }
}
