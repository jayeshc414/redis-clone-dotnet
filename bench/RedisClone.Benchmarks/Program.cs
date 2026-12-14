using BenchmarkDotNet.Running;
using RedisClone.Benchmarks;

if (args is ["resize-pause", ..])
{
    ResizePauseProbe.Run();
    return;
}

BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args);
