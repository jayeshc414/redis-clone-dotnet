using System.Diagnostics;
using static RedisClone.Tests.Support.RespAssert;

namespace RedisClone.Tests.Support;

/// <summary>
/// Parks clients in every kind of blocking command, then serves them with ordinary writes, so a test can
/// check that what the waiters popped reaches the AOF and replicas as plain pops (keys share a hash tag).
/// </summary>
public static class BlockingWorkload
{
    private static readonly string[][] Waits =
    [
        ["BLPOP", "{bw}q", "0"],
        ["BRPOP", "{bw}q", "0"],
        ["BLMOVE", "{bw}src", "{bw}dst", "LEFT", "RIGHT", "0"],
        ["BRPOPLPUSH", "{bw}src", "{bw}dst", "0"],
        ["BLMPOP", "0", "2", "{bw}none", "{bw}l2", "RIGHT", "COUNT", "2"],
        ["BZPOPMIN", "{bw}z", "0"],
        ["BZPOPMAX", "{bw}z", "0"],
        ["BZMPOP", "0", "1", "{bw}z2", "MAX", "COUNT", "2"],
    ];

    public static void Run(int port)
    {
        var waiters = new List<RawClient>();
        using var c = new RawClient(port);
        try
        {
            foreach (var cmd in Waits)
            {
                var w = new RawClient(port);
                waiters.Add(w);
                w.Send(CommandHarness.Encode(cmd));
                WaitBlocked(c, waiters.Count);
            }

            c.Command("RPUSH", "{bw}q", "a", "b", "c");
            c.Command("RPUSH", "{bw}src", "x", "y", "z");
            c.Command("RPUSH", "{bw}l2", "1", "2", "3");
            c.Command("ZADD", "{bw}z", "1", "lo", "2", "mid", "3", "hi");
            c.Command("ZADD", "{bw}z2", "1", "a", "2", "b", "3", "c");
            foreach (var w in waiters) Assert.NotEqual(RedisClone.Protocol.RespPrefix.Error, w.Read().Type);

            // A timed-out wait changes nothing.
            Nil(c.Command("BLPOP", "{bw}empty", "0.01"));
        }
        finally
        {
            foreach (var w in waiters) w.Dispose();
        }
    }

    private static void WaitBlocked(RawClient c, int n)
    {
        var sw = Stopwatch.StartNew();
        while (true)
        {
            var info = Bulk(c.Command("INFO", "clients"))!;
            if (info.Contains($"blocked_clients:{n}\r\n", StringComparison.Ordinal)) return;
            if (sw.ElapsedMilliseconds > 5000) throw new TimeoutException($"expected {n} blocked clients: {info}");
            Thread.Sleep(5);
        }
    }
}
