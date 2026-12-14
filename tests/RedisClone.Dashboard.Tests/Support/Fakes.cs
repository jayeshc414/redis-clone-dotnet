using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using RedisClone.Dashboard.Services;
using RedisClone.Protocol;

namespace RedisClone.Dashboard.Tests.Support;

/// <summary>Builds replies the way the server would send them.</summary>
public static class Resp
{
    public static RespValue Ok => Simple("OK");

    public static RespValue Simple(string s) => new() { Type = RespPrefix.SimpleString, Bytes = Encoding.UTF8.GetBytes(s) };

    public static RespValue Bulk(string? s) => s is null ? new RespValue { Type = RespPrefix.BulkString } : new() { Type = RespPrefix.BulkString, Bytes = Encoding.UTF8.GetBytes(s) };

    public static RespValue Int(long n) => new() { Type = RespPrefix.Integer, Integer = n };

    public static RespValue Error(string s) => new() { Type = RespPrefix.Error, Bytes = Encoding.UTF8.GetBytes(s) };

    public static RespValue Array(params RespValue[] items) => new() { Type = RespPrefix.Array, Items = items };

    public static RespValue Bulks(params string[] items) => Array([.. items.Select(Bulk)]);
}

/// <summary>An in-memory client: replies come from a handler, every command sent is recorded.</summary>
public sealed class FakeRedisClient(string endpoint, Func<string[], RespValue> handler) : IRedisClient
{
    public List<string> Commands { get; } = [];

    public string Endpoint { get; } = endpoint;

    public bool IsConnected { get; set; } = true;

    public bool Disposed { get; private set; }

    public Task<RespValue> ExecuteAsync(IReadOnlyList<string> args, CancellationToken ct = default)
    {
        lock (Commands) Commands.Add(string.Join(' ', args));
        return Task.FromResult(handler([.. args]));
    }

    public async Task<RespValue[]> PipelineAsync(IReadOnlyList<IReadOnlyList<string>> commands, CancellationToken ct = default)
    {
        var replies = new RespValue[commands.Count];
        for (int i = 0; i < replies.Length; i++) replies[i] = await ExecuteAsync(commands[i], ct);
        return replies;
    }

    public ValueTask DisposeAsync()
    {
        Disposed = true;
        return ValueTask.CompletedTask;
    }

    public bool Sent(string command)
    {
        lock (Commands) return Commands.Contains(command);
    }
}

/// <summary>Hands out fake clients per endpoint; an endpoint without a handler refuses connections.</summary>
public sealed class FakeConnector : IRedisConnector
{
    public Dictionary<string, Func<string[], RespValue>> Handlers { get; } = new(StringComparer.OrdinalIgnoreCase);

    public Dictionary<string, FakeRedisClient> Shared { get; } = new(StringComparer.OrdinalIgnoreCase);

    public List<FakeRedisClient> Opened { get; } = [];

    public Task<IRedisClient> GetSharedAsync(string endpoint, CancellationToken ct = default)
    {
        if (!Handlers.TryGetValue(endpoint, out var h)) throw new IOException("Connection refused");
        if (!Shared.TryGetValue(endpoint, out var c)) Shared[endpoint] = c = new FakeRedisClient(endpoint, h);
        return Task.FromResult<IRedisClient>(c);
    }

    public Task<IRedisClient> OpenAsync(string endpoint, CancellationToken ct = default)
    {
        if (!Handlers.TryGetValue(endpoint, out var h)) throw new IOException("Connection refused");
        var c = new FakeRedisClient(endpoint, h);
        Opened.Add(c);
        return Task.FromResult<IRedisClient>(c);
    }
}

public static class TestServices
{
    /// <summary>Registers a session over the given connector, with polling paused.</summary>
    public static DashboardSession AddDashboard(this BunitContext ctx, IRedisConnector connector, params string[] servers)
    {
        var options = Options.Create(new DashboardOptions { Servers = [.. servers], RefreshSeconds = 0 });
        var session = new DashboardSession(connector, options);
        ctx.Services.AddSingleton(connector);
        ctx.Services.AddSingleton(session);
        return session;
    }
}

/// <summary>A canned INFO reply.</summary>
public static class SampleInfo
{
    public const string Primary =
        "# Server\r\nredis_version:7.2.4\r\nimplementation:redis-clone-dotnet\r\nuptime_in_seconds:3725\r\nexecution_mode:sharded\r\nshards:4\r\n\r\n" +
        "# Clients\r\nconnected_clients:12\r\n\r\n" +
        "# Memory\r\nused_memory:15728640\r\nused_memory_rss:41943040\r\n\r\n" +
        "# Stats\r\ntotal_commands_processed:1000\r\ninstantaneous_ops_per_sec:250\r\nkeyspace_hits:90\r\nkeyspace_misses:10\r\n\r\n" +
        "# Replication\r\nrole:master\r\nconnected_slaves:1\r\nslave0:ip=127.0.0.1,port=7002,state=online,offset=900,lag=1\r\nmaster_repl_offset:1000\r\n\r\n" +
        "# Commandstats\r\ncmdstat_get:calls=600,usec=1200,usec_per_call=2.00\r\ncmdstat_set:calls=300,usec=900,usec_per_call=3.00\r\ncmdstat_hset:calls=100,usec=500,usec_per_call=5.00\r\n\r\n" +
        "# Keyspace\r\ndb0:keys=1500,expires=20,avg_ttl=0\r\ndb2:keys=34,expires=0,avg_ttl=0\r\n";

    public const string Replica =
        "# Server\r\nredis_version:7.2.4\r\nexecution_mode:single\r\nshards:1\r\n\r\n" +
        "# Replication\r\nrole:slave\r\nmaster_host:127.0.0.1\r\nmaster_port:7001\r\nmaster_link_status:up\r\nmaster_last_io_seconds_ago:0\r\nslave_repl_offset:800\r\n\r\n";

    /// <summary>A handler answering INFO and PING, deferring everything else.</summary>
    public static Func<string[], RespValue> Server(string info, Func<string[], RespValue?>? other = null) => args =>
        args[0].ToUpperInvariant() switch
        {
            "INFO" => Resp.Bulk(info),
            "PING" => Resp.Simple("PONG"),
            _ => other?.Invoke(args) ?? Resp.Error("ERR unknown command"),
        };
}
