using RedisClone.Network;
using RedisClone.Server;

ServerConfig config;
try
{
    config = ServerConfig.FromArgs(args);
}
catch (ArgumentException ex)
{
    Console.Error.WriteLine(ex.Message);
    Console.Error.WriteLine("usage: redis-clone [--port 6379] [--bind 0.0.0.0] [--execution-mode single|sharded] [--shards N] [--appendonly yes|no] [--dir path] ...");
    return 1;
}

await using var server = new RedisServer(config);
await server.StartAsync();
Console.WriteLine($"redis-clone {server.State.Version} ({config.Mode}, {server.State.Executor.Shards.Count} shard(s)) listening on {server.LocalEndPoint}, pid {Environment.ProcessId}");

var stop = new TaskCompletionSource();
using var sigint = System.Runtime.InteropServices.PosixSignalRegistration.Create(System.Runtime.InteropServices.PosixSignal.SIGINT, ctx => { ctx.Cancel = true; stop.TrySetResult(); });
using var sigterm = System.Runtime.InteropServices.PosixSignalRegistration.Create(System.Runtime.InteropServices.PosixSignal.SIGTERM, ctx => { ctx.Cancel = true; stop.TrySetResult(); });
await Task.WhenAny(stop.Task, server.Stopped);

Console.WriteLine("shutting down...");
await server.StopAsync();
Console.WriteLine("bye");
return 0;
