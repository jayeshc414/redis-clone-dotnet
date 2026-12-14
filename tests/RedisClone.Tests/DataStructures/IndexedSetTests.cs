using System.Diagnostics;
using System.Text;
using RedisClone.DataStructures;
using RedisClone.Tests.Support;
using static RedisClone.Tests.Support.RespAssert;

namespace RedisClone.Tests.DataStructures;

public class IndexedSetTests
{
    private static byte[] B(string s) => Encoding.ASCII.GetBytes(s);

    [Fact]
    public void Add_remove_contains_keep_positions_dense()
    {
        var s = new IndexedSet();
        Assert.True(s.Add(B("a")));
        Assert.True(s.Add(B("b")));
        Assert.True(s.Add(B("c")));
        Assert.False(s.Add(B("b")));
        Assert.Equal(3, s.Count);

        Assert.True(s.Remove("a"u8)); // "c" moves into slot 0
        Assert.False(s.Remove("a"u8));
        Assert.False(s.Contains("a"u8));
        Assert.True(s.Contains("c"u8));
        Assert.Equal(2, s.Count);
        Assert.Equal(["b", "c"], Enumerable.Range(0, s.Count).Select(i => Encoding.ASCII.GetString(s[i])).Order());

        var popped = s.RemoveAt(1);
        Assert.False(s.Contains(popped));
        Assert.Single(s);
    }

    [Fact]
    public void Matches_a_reference_set_under_random_operations()
    {
        var s = new IndexedSet();
        var reference = new HashSet<string>();
        var rnd = new Random(42);
        for (int i = 0; i < 20_000; i++)
        {
            var m = $"m{rnd.Next(500)}";
            switch (rnd.Next(3))
            {
                case 0: Assert.Equal(reference.Add(m), s.Add(B(m))); break;
                case 1: Assert.Equal(reference.Remove(m), s.Remove(B(m))); break;
                case 2 when s.Count > 0: reference.Remove(Encoding.ASCII.GetString(s.RemoveAt(rnd.Next(s.Count)))); break;
            }

            Assert.Equal(reference.Count, s.Count);
        }

        Assert.Equal(reference.Order(), s.Select(m => Encoding.ASCII.GetString(m)).Order());
        for (int i = 0; i < s.Count; i++) Assert.True(s.Contains(s[i]));
    }
}

public class SetRandomAccessTests(ServerFixture fx) : IClassFixture<ServerFixture>
{
    [Fact]
    public void Spop_and_srandmember_do_not_scan_the_set()
    {
        using var c = new RawClient(fx.Port);
        c.Command("DEL", "big");
        var args = new List<string> { "SADD", "big" };
        args.AddRange(Enumerable.Range(0, 200_000).Select(i => $"m{i}"));
        Assert.Equal(200_000, Int(c.Command([.. args])));

        // 5000 pops from a 200k set: O(n) per pop would be ~10^9 steps, O(1) is milliseconds.
        var sw = Stopwatch.StartNew();
        var seen = new HashSet<string>();
        for (int i = 0; i < 5000; i++) Assert.True(seen.Add(Bulk(c.Command("SPOP", "big"))!));
        for (int i = 0; i < 5000; i++) Assert.NotNull(Bulk(c.Command("SRANDMEMBER", "big")));
        Assert.Equal(195_000, Int(c.Command("SCARD", "big")));
        Assert.True(sw.ElapsedMilliseconds < 10_000, $"took {sw.ElapsedMilliseconds} ms");

        Assert.Equal(10, Array(c.Command("SPOP", "big", "10")).Distinct().Count());
        Assert.Equal(194_990, Int(c.Command("SCARD", "big")));
        foreach (var m in seen.Take(100)) Assert.Equal(0, Int(c.Command("SISMEMBER", "big", m)));
    }
}
