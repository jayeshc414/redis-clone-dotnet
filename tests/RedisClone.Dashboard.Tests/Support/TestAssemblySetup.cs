using System.Runtime.CompilerServices;

namespace RedisClone.Dashboard.Tests.Support;

internal static class TestAssemblySetup
{
    /// <summary>The in-process servers share the thread pool with the tests: start with enough threads (see RedisClone.Tests).</summary>
    [ModuleInitializer]
    internal static void Init()
    {
        ThreadPool.GetMinThreads(out int worker, out int io);
        ThreadPool.SetMinThreads(Math.Max(worker, 32), Math.Max(io, 32));
    }
}
