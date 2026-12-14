using RedisClone.Network;
using RedisClone.Server;

namespace RedisClone.Tests.Support;

/// <summary>A real TCP server on an ephemeral port, shared by a test class.</summary>
public class ServerFixture : IAsyncLifetime
{
    public RedisServer Server { get; private set; } = null!;

    public int Port => Server.LocalEndPoint!.Port;

    protected virtual ServerConfig CreateConfig() => new() { Port = 0, Bind = "127.0.0.1" };

    public async ValueTask InitializeAsync()
    {
        Server = new RedisServer(CreateConfig());
        await Server.StartAsync();
    }

    public async ValueTask DisposeAsync() => await Server.DisposeAsync();
}
