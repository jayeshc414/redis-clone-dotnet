using System.Diagnostics;
using static RedisClone.Tests.Support.RespAssert;

namespace RedisClone.Tests.Support;

/// <summary>
/// Every kind of stream change, including the time-dependent ones (auto IDs, deliveries, claims), so a
/// test can check that a reloaded server or a replica ends up with the same streams and groups.
/// All keys share the {sw} hash tag.
/// </summary>
public static class StreamWorkload
{
    public static void Run(int port)
    {
        using var c = new RawClient(port);
        for (int i = 0; i < 30; i++) c.Command("XADD", "{sw}s", "*", "n", i.ToString(), "f", "v");
        c.Command("XADD", "{sw}s", "MAXLEN", "~", "5", "*", "n", "approx"); // removes nothing: one chunk
        c.Command("XADD", "{sw}s", "MAXLEN", "25", "*", "n", "exact");
        c.Command("XTRIM", "{sw}s", "MAXLEN", "=", "20");
        List<string> Ids() => c.Command("XRANGE", "{sw}s", "-", "+").Items!.Select(e => e.Items![0].AsString()!).ToList();
        var ids = Ids();
        c.Command("XDEL", "{sw}s", ids[0]);
        c.Command("XDEL", "{sw}s", ids[4], ids[8]);

        Ok(c.Command("XGROUP", "CREATE", "{sw}s", "g", "0"));
        Ok(c.Command("XGROUP", "CREATE", "{sw}s", "late", "$"));
        c.Command("XREADGROUP", "GROUP", "g", "c1", "COUNT", "5", "STREAMS", "{sw}s", ">");
        c.Command("XREADGROUP", "GROUP", "g", "c2", "COUNT", "3", "STREAMS", "{sw}s", ">");
        c.Command("XREADGROUP", "GROUP", "g", "c2", "STREAMS", "{sw}s", "0"); // history read bumps delivery counts
        c.Command("XREADGROUP", "GROUP", "g", "c3", "COUNT", "2", "NOACK", "STREAMS", "{sw}s", ">");
        var pending = c.Command("XPENDING", "{sw}s", "g", "-", "+", "100").Items!.Select(r => r.Items![0].AsString()!).ToList();
        c.Command("XACK", "{sw}s", "g", pending[0], pending[1]);
        c.Command("XCLAIM", "{sw}s", "g", "c4", "0", pending[2], "IDLE", "5000", "RETRYCOUNT", "9");
        c.Command("XCLAIM", "{sw}s", "g", "c4", "0", pending[3], "JUSTID");
        c.Command("XAUTOCLAIM", "{sw}s", "g", "c5", "0", "0", "COUNT", "2");
        c.Command("XDEL", "{sw}s", pending[6]); // still pending: XAUTOCLAIM below drops it from the PEL
        c.Command("XAUTOCLAIM", "{sw}s", "g", "c5", "0", "0", "COUNT", "10", "JUSTID");
        c.Command("XGROUP", "CREATECONSUMER", "{sw}s", "g", "idle");
        c.Command("XGROUP", "DELCONSUMER", "{sw}s", "g", "c1");
        Ok(c.Command("XGROUP", "CREATE", "{sw}s", "g2", "0", "ENTRIESREAD", "0"));
        Ok(c.Command("XGROUP", "SETID", "{sw}s", "g2", ids[10]));
        c.Command("XREADGROUP", "GROUP", "g2", "x", "COUNT", "1", "STREAMS", "{sw}s", ">");

        // An empty stream that only exists for its group and metadata.
        Ok(c.Command("XGROUP", "CREATE", "{sw}empty", "g", "$", "MKSTREAM"));
        c.Command("XADD", "{sw}t", "5-1", "a", "1");
        c.Command("XDEL", "{sw}t", "5-1");
        Ok(c.Command("XSETID", "{sw}t", "100-0", "ENTRIESADDED", "50", "MAXDELETEDID", "90-0"));

        // A blocked XREADGROUP served by a later XADD.
        using var w = new RawClient(port);
        w.Send(CommandHarness.Encode("XREADGROUP", "GROUP", "late", "waiter", "BLOCK", "0", "STREAMS", "{sw}s", ">"));
        var sw = Stopwatch.StartNew();
        while (!Bulk(c.Command("INFO", "clients"))!.Contains("blocked_clients:1\r\n", StringComparison.Ordinal))
        {
            if (sw.ElapsedMilliseconds > 5000) throw new TimeoutException("XREADGROUP never blocked");
            Thread.Sleep(5);
        }

        c.Command("XADD", "{sw}s", "*", "n", "wake");
        Assert.Equal("{sw}s", w.Read().Items![0].Items![0].AsString());
    }
}
