using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using RedisClone.Server;

namespace RedisClone.Network;

/// <summary>The TCP front end: accepts sockets and runs one <see cref="RedisConnection"/> per client.</summary>
public sealed class RedisServer : IAsyncDisposable
{
    private readonly CancellationTokenSource _shutdown = new();
    private readonly ConcurrentDictionary<long, (SocketTransport Transport, Task Task)> _connections = new();
    private Socket? _listener;
    private Task? _acceptLoop;

    public RedisServer(ServerConfig config, TimeProvider? time = null)
    {
        State = new ServerState(config, time);
        State.Executor = config.Mode == ExecutionMode.Single
            ? new SingleThreadExecutor(State)
            : throw new NotSupportedException("sharded mode arrives in M6");

        // A disconnected client must not keep receiving messages or holding WATCHes.
        State.DisconnectHooks.Add(session =>
        {
            State.PubSub.UnsubscribeAll(session, notify: false);
            return session.Transaction is null
                ? Task.CompletedTask
                : State.Executor.RunExclusiveAsync(() =>
                {
                    foreach (var shard in State.Executor.Shards) shard.Watches.UnwatchAll(session);
                });
        });
    }

    public ServerState State { get; }

    public IPEndPoint? LocalEndPoint => _listener?.LocalEndPoint as IPEndPoint;

    /// <summary>Raised before accepting connections (persistence loads data here).</summary>
    public List<Func<RedisServer, Task>> StartupHooks { get; } = [];

    /// <summary>Raised during shutdown after the listener closed (final fsync, snapshot).</summary>
    public List<Func<RedisServer, Task>> ShutdownHooks { get; } = [];

    public async Task StartAsync()
    {
        State.Executor.Start();
        foreach (var hook in StartupHooks) await hook(this).ConfigureAwait(false);

        var address = State.Config.Bind is "0.0.0.0" or "*" ? IPAddress.Any : IPAddress.Parse(State.Config.Bind);
        _listener = new Socket(address.AddressFamily, SocketType.Stream, ProtocolType.Tcp);
        _listener.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, true);
        _listener.Bind(new IPEndPoint(address, State.Config.Port));
        _listener.Listen(511); // tcp-backlog default
        _acceptLoop = AcceptLoopAsync(_listener);
    }

    private async Task AcceptLoopAsync(Socket listener)
    {
        while (!_shutdown.IsCancellationRequested)
        {
            Socket socket;
            try
            {
                socket = await listener.AcceptAsync(_shutdown.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { break; }
            catch (ObjectDisposedException) { break; }
            catch (SocketException) { continue; }

            if (State.Clients.Count >= State.Config.MaxClients)
            {
                State.OnClientRejected();
                try { socket.Send("-ERR max number of clients reached\r\n"u8); } catch (SocketException) { }
                socket.Close();
                continue;
            }

            Accept(socket);
        }
    }

    private void Accept(Socket socket)
    {
        var transport = new SocketTransport(socket);
        var session = new ClientSession(transport.RemoteAddress, transport.LocalAddress);
        session.CloseConnection = _ => transport.Abort();
        State.OnClientConnected(session);
        transport.Start();
        var connection = new RedisConnection(transport, session, State);
        var task = RunConnectionAsync(connection, transport);
        _connections[session.Id] = (transport, task);
    }

    private async Task RunConnectionAsync(RedisConnection connection, SocketTransport transport)
    {
        await Task.Yield(); // never run the first read inline on the accept loop
        var session = connection.Session;
        try
        {
            await connection.RunAsync(_shutdown.Token).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine($"client {session.Id} failed: {ex.Message}");
        }
        finally
        {
            await OnDisconnectAsync(session).ConfigureAwait(false);
            await transport.DisposeAsync().ConfigureAwait(false);
            _connections.TryRemove(session.Id, out _);
            session.Dispose();
        }
    }

    private async Task OnDisconnectAsync(ClientSession session)
    {
        State.OnClientDisconnected(session);
        foreach (var hook in State.DisconnectHooks)
        {
            try
            {
                await hook(session).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                Console.Error.WriteLine($"disconnect hook failed: {ex.Message}");
            }
        }
    }

    public async Task StopAsync()
    {
        if (_shutdown.IsCancellationRequested) return;
        _shutdown.Cancel();
        _listener?.Close();
        if (_acceptLoop is not null) await _acceptLoop.ConfigureAwait(false);

        foreach (var (transport, _) in _connections.Values) transport.Abort();
        await Task.WhenAll(_connections.Values.Select(c => c.Task)).WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        foreach (var hook in ShutdownHooks) await hook(this).ConfigureAwait(false);
        State.Executor.Dispose();
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            await StopAsync().ConfigureAwait(false);
        }
        catch (TimeoutException) { }

        _shutdown.Dispose();
    }
}
