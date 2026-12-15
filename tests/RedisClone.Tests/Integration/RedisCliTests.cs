using System.Diagnostics;
using RedisClone.Tests.Support;

namespace RedisClone.Tests.Integration;

/// <summary>Drives the real redis-cli binary against the server. Skipped where redis-cli is not installed.</summary>
public class RedisCliTests(ServerFixture fx) : IClassFixture<ServerFixture>
{
    private static readonly bool Available = File.Exists("/usr/bin/redis-cli") || File.Exists("/usr/local/bin/redis-cli");

    private string Cli(params string[] args)
    {
        var psi = new ProcessStartInfo("redis-cli") { RedirectStandardOutput = true, RedirectStandardError = true, RedirectStandardInput = true };
        psi.ArgumentList.Add("-p");
        psi.ArgumentList.Add(fx.Port.ToString());
        foreach (var a in args) psi.ArgumentList.Add(a);
        using var p = Process.Start(psi)!;
        p.StandardInput.Close();
        string output = p.StandardOutput.ReadToEnd();
        p.WaitForExit(10_000);
        return output.TrimEnd('\n');
    }

    [Fact]
    public void Basic_commands()
    {
        Assert.SkipUnless(Available, "redis-cli not installed");
        Assert.Equal("PONG", Cli("PING"));
        Assert.Equal("OK", Cli("SET", "cli:k", "hello world"));
        Assert.Equal("hello world", Cli("GET", "cli:k"));
        Assert.Equal("11", Cli("STRLEN", "cli:k"));
        Assert.Equal("", Cli("GET", "cli:none"));
        Assert.StartsWith("ERR unknown command", Cli("NOPE"));
    }

    [Fact]
    public async Task Blpop_waits_for_a_push_from_another_cli()
    {
        Assert.SkipUnless(Available, "redis-cli not installed");
        Cli("DEL", "cli:bq");
        var psi = new ProcessStartInfo("redis-cli", ["-p", fx.Port.ToString(), "BLPOP", "cli:bq", "10"]) { RedirectStandardOutput = true };
        using var waiter = Process.Start(psi)!;
        var output = waiter.StandardOutput.ReadToEndAsync(TestContext.Current.CancellationToken);
        var sw = Stopwatch.StartNew();
        while (!Cli("CLIENT", "LIST").Contains("flags=b", StringComparison.Ordinal))
        {
            Assert.True(sw.ElapsedMilliseconds < 5000, "redis-cli never blocked");
            await Task.Delay(10, TestContext.Current.CancellationToken);
        }

        Assert.Equal("1", Cli("RPUSH", "cli:bq", "hello"));
        Assert.Equal("cli:bq\nhello", (await output).TrimEnd('\n'));
        Assert.Equal("", Cli("BLPOP", "cli:bq", "0.05"));
    }

    [Fact]
    public async Task Xread_block_waits_for_xadd_from_another_cli()
    {
        Assert.SkipUnless(Available, "redis-cli not installed");
        Cli("DEL", "cli:xs");
        var psi = new ProcessStartInfo("redis-cli", ["-p", fx.Port.ToString(), "XREAD", "BLOCK", "10000", "STREAMS", "cli:xs", "$"]) { RedirectStandardOutput = true };
        using var waiter = Process.Start(psi)!;
        var output = waiter.StandardOutput.ReadToEndAsync(TestContext.Current.CancellationToken);
        var sw = Stopwatch.StartNew();
        while (!Cli("CLIENT", "LIST").Contains("cmd=xread", StringComparison.Ordinal) || !Cli("CLIENT", "LIST").Contains("flags=b", StringComparison.Ordinal))
        {
            Assert.True(sw.ElapsedMilliseconds < 5000, "redis-cli never blocked");
            await Task.Delay(10, TestContext.Current.CancellationToken);
        }

        Assert.Equal("7-1", Cli("XADD", "cli:xs", "7-1", "sensor", "42"));
        Assert.Equal("cli:xs\n7-1\nsensor\n42", (await output).TrimEnd('\n'));
    }

    [Fact]
    public void Resp3_mode()
    {
        Assert.SkipUnless(Available, "redis-cli not installed");
        Cli("SET", "cli:r3", "v");
        Assert.Equal("v", Cli("-3", "GET", "cli:r3"));
    }

    [Fact]
    public void Pipe_mode_mass_insert()
    {
        Assert.SkipUnless(Available, "redis-cli not installed");
        var psi = new ProcessStartInfo("redis-cli", ["-p", fx.Port.ToString(), "--pipe"]) { RedirectStandardInput = true, RedirectStandardOutput = true };
        using var p = Process.Start(psi)!;
        for (int i = 0; i < 10_000; i++)
        {
            p.StandardInput.BaseStream.Write(CommandHarness.Encode("SET", $"cli:mass:{i}", i.ToString()));
        }

        p.StandardInput.Close();
        var output = p.StandardOutput.ReadToEnd();
        p.WaitForExit(30_000);
        Assert.Contains("errors: 0, replies: 10000", output);
        Assert.Equal("9999", Cli("GET", "cli:mass:9999"));
    }

    [Fact]
    public void Scan_iteration()
    {
        Assert.SkipUnless(Available, "redis-cli not installed");
        for (int i = 0; i < 50; i++) Cli("SET", $"cli:scan:{i}", "v");
        var keys = Cli("--scan", "--pattern", "cli:scan:*").Split('\n');
        Assert.Equal(50, keys.Distinct().Count());
    }

    [Fact]
    public async Task Replica_mode_receives_the_stream()
    {
        Assert.SkipUnless(Available, "redis-cli not installed");
        // redis-cli --replica performs the replica handshake (REPLCONF, SYNC), skips the snapshot and
        // prints every command the primary propagates. stdbuf: it block-buffers stdout into a pipe.
        var psi = new ProcessStartInfo("stdbuf", ["-oL", "redis-cli", "-p", fx.Port.ToString(), "--replica"])
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        var lines = new System.Collections.Concurrent.ConcurrentQueue<string>();
        using var p = new Process { StartInfo = psi };
        p.OutputDataReceived += (_, e) => { if (e.Data is not null) lines.Enqueue(e.Data); };
        p.ErrorDataReceived += (_, e) => { if (e.Data is not null) lines.Enqueue("stderr: " + e.Data); };
        p.Start();
        p.BeginOutputReadLine();
        p.BeginErrorReadLine();
        try
        {
            string key = $"cli:repl:{Guid.NewGuid():N}";
            string expected = $"\"SET\",\"{key}\",\"streamed\"";
            Assert.True(await Until(() => lines.Any(l => l.Contains("Logging commands from master", StringComparison.Ordinal))), "redis-cli never finished syncing: " + string.Join("\n", lines));
            Cli("SET", key, "streamed");
            bool seen = await Until(() => lines.Contains(expected));
            Assert.True(seen, "redis-cli printed:\n" + string.Join("\n", lines));
        }
        finally
        {
            p.Kill(entireProcessTree: true);
        }
    }

    private static async Task<bool> Until(Func<bool> condition)
    {
        var sw = Stopwatch.StartNew();
        while (!condition())
        {
            if (sw.ElapsedMilliseconds > 10_000) return false;
            await Task.Delay(20);
        }

        return true;
    }
}
