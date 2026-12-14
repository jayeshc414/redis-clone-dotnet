using System.Diagnostics;
using Microsoft.Extensions.Options;
using RedisClone.Dashboard.Services;
using RedisClone.Network;
using RedisClone.Server;

namespace RedisClone.Dashboard.Tests.Integration;

/// <summary>Starts real redis-clone servers in-process on ephemeral ports.</summary>
public sealed class Servers : IAsyncDisposable
{
    private readonly List<RedisServer> _servers = [];

    public async Task<string> StartAsync(Action<ServerConfig>? configure = null)
    {
        var cfg = new ServerConfig
        {
            Port = 0,
            Bind = "127.0.0.1",
            Dir = Directory.CreateTempSubdirectory("rc-dash-").FullName,
        };
        configure?.Invoke(cfg);
        var server = new RedisServer(cfg);
        await server.StartAsync();
        _servers.Add(server);
        return $"127.0.0.1:{server.LocalEndPoint!.Port}";
    }

    public static RedisConnector Connector(string? password = null) => new(Options.Create(new DashboardOptions { Password = password }));

    public static async Task Until(Func<Task<bool>> condition, string what, int timeoutMs = 10_000)
    {
        var sw = Stopwatch.StartNew();
        while (!await condition())
        {
            if (sw.ElapsedMilliseconds > timeoutMs) throw new TimeoutException($"timed out waiting for {what}");
            await Task.Delay(25);
        }
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var s in Enumerable.Reverse(_servers)) await s.DisposeAsync();
    }
}
