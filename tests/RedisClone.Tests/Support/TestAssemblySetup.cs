using System.Runtime.CompilerServices;

namespace RedisClone.Tests.Support;

internal static class TestAssemblySetup
{
    /// <summary>
    /// The servers under test share this process's thread pool with the tests themselves, and many
    /// tests use blocking sockets (RawClient) on pool threads. With few cores the pool's slow thread
    /// injection (hill climbing) then starves the servers' async continuations, so unrelated
    /// connections time out. A real deployment does not share its pool with blocking clients.
    /// </summary>
    [ModuleInitializer]
    internal static void Init()
    {
        ThreadPool.GetMinThreads(out int worker, out int io);
        ThreadPool.SetMinThreads(Math.Max(worker, 64), Math.Max(io, 64));
    }
}
