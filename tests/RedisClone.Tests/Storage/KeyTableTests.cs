using System.Text;
using RedisClone.Storage;

namespace RedisClone.Tests.Storage;

public class KeyTableTests
{
    private static byte[] K(int i) => Encoding.ASCII.GetBytes($"key:{i}");
    private static RedisEntry E(int i) => new(K(i), new RedisString(K(i)));

    [Fact]
    public void Add_find_remove_through_growth_and_shrink()
    {
        var t = new KeyTable();
        for (int i = 0; i < 10_000; i++) t.Add(E(i));
        Assert.Equal(10_000, t.Count);
        for (int i = 0; i < 10_000; i++) Assert.NotNull(t.Find(K(i)));
        Assert.Null(t.Find("missing"u8));

        for (int i = 0; i < 9_990; i++) Assert.NotNull(t.Remove(K(i)));
        Assert.Equal(10, t.Count);
        while (t.IsRehashing) t.RehashStep(1000);
        Assert.True(t.BucketCount <= 64, $"table did not shrink: {t.BucketCount}");
        for (int i = 9_990; i < 10_000; i++) Assert.NotNull(t.Find(K(i)));
    }

    [Fact]
    public void Shrink_is_not_lost_when_deletes_finish_during_a_rehash()
    {
        // Regression: deletes while a rehash is running cannot start a shrink. Repeat with many random
        // hash seeds' worth of key sets to make the interleaving likely.
        for (int round = 0; round < 50; round++)
        {
            var t = new KeyTable();
            for (int i = 0; i < 3000; i++) t.Add(E(i + round * 3000));
            for (int i = 0; i < 2995; i++) t.Remove(K(i + round * 3000));
            for (int tick = 0; tick < 100; tick++) t.RehashFor(TimeSpan.FromMilliseconds(1));
            Assert.True(t.BucketCount <= 64, $"round {round}: {t.BucketCount} buckets for {t.Count} keys");
        }
    }

    [Fact]
    public void Rehash_is_incremental()
    {
        var t = new KeyTable();
        for (int i = 0; i < 4096; i++) t.Add(E(i));
        while (t.RehashStep(1000)) { }
        t.Add(E(5000)); // crosses load factor 1: a rehash starts but does not complete in one call
        Assert.True(t.IsRehashing);
        // Lookups work for keys in both tables mid-rehash.
        for (int i = 0; i < 4096; i++) Assert.NotNull(t.Find(K(i)));
        Assert.NotNull(t.Find(K(5000)));
    }

    [Fact]
    public void Scan_returns_every_stable_key_even_while_table_grows()
    {
        var t = new KeyTable();
        for (int i = 0; i < 1000; i++) t.Add(E(i));
        var seen = new HashSet<string>();
        ulong cursor = 0;
        int next = 1000;
        do
        {
            cursor = t.Scan(cursor, e => seen.Add(Encoding.ASCII.GetString(e.Key)));
            // Growth between SCAN calls: forces several resizes, some caught mid-rehash.
            if (next < 20_000) for (int j = 0; j < 50; j++) t.Add(E(next++));
        }
        while (cursor != 0);

        for (int i = 0; i < 1000; i++) Assert.Contains($"key:{i}", seen);
    }

    [Fact]
    public void Scan_survives_shrinking()
    {
        var t = new KeyTable();
        for (int i = 0; i < 5000; i++) t.Add(E(i));
        var seen = new HashSet<string>();
        ulong cursor = 0;
        int removeNext = 100;
        do
        {
            cursor = t.Scan(cursor, e => seen.Add(Encoding.ASCII.GetString(e.Key)));
            for (int j = 0; j < 100 && removeNext < 5000; j++) t.Remove(K(removeNext++));
        }
        while (cursor != 0);

        for (int i = 0; i < 100; i++) Assert.Contains($"key:{i}", seen);
    }

    [Fact]
    public void Random_covers_all_keys()
    {
        var t = new KeyTable();
        for (int i = 0; i < 20; i++) t.Add(E(i));
        var rnd = new Random(1);
        var seen = new HashSet<string>();
        for (int i = 0; i < 2000; i++) seen.Add(Encoding.ASCII.GetString(t.GetRandom(rnd)!.Key));
        Assert.Equal(20, seen.Count);
        Assert.Null(new KeyTable().GetRandom(rnd));
    }

    [Fact]
    public void Span_lookup_matches_array_lookup()
    {
        var t = new KeyTable();
        t.Add(new RedisEntry("abc"u8.ToArray(), new RedisString(1)));
        Span<byte> buf = stackalloc byte[3];
        "abc"u8.CopyTo(buf);
        Assert.NotNull(t.Find(buf));
    }
}

public class GlobMatcherTests
{
    [Theory]
    [InlineData("*", "", true)]
    [InlineData("*", "anything", true)]
    [InlineData("h?llo", "hello", true)]
    [InlineData("h?llo", "hllo", false)]
    [InlineData("h*llo", "heeeello", true)]
    [InlineData("h[ae]llo", "hallo", true)]
    [InlineData("h[ae]llo", "hillo", false)]
    [InlineData("h[^e]llo", "hallo", true)]
    [InlineData("h[^e]llo", "hello", false)]
    [InlineData("h[a-b]llo", "hbllo", true)]
    [InlineData("h[a-b]llo", "hcllo", false)]
    [InlineData("h\\*llo", "h*llo", true)]
    [InlineData("h\\*llo", "hello", false)]
    [InlineData("user:*:name", "user:42:name", true)]
    [InlineData("user:*:name", "user:42:age", false)]
    [InlineData("a*", "", false)]
    [InlineData("[abc", "a", true)]
    public void Matches_like_redis(string pattern, string text, bool expected) =>
        Assert.Equal(expected, GlobMatcher.IsMatch(Encoding.ASCII.GetBytes(pattern), Encoding.ASCII.GetBytes(text)));

    [Fact]
    public void Case_insensitive_option() =>
        Assert.True(GlobMatcher.IsMatch("PORT"u8, "port"u8, ignoreCase: true));

    [Fact]
    public void Pathological_pattern_terminates()
    {
        var pattern = Encoding.ASCII.GetBytes(string.Concat(Enumerable.Repeat("*a", 30)) + "b");
        var text = Encoding.ASCII.GetBytes(new string('a', 60));
        Assert.False(GlobMatcher.IsMatch(pattern, text));
    }
}

public class DatabaseExpiryTests
{
    [Fact]
    public void Lazy_expiry_hides_and_deletes_on_access()
    {
        var db = new Database(0);
        var e = db.Set("k"u8, new RedisString(1), nowMs: 1000);
        db.SetExpiry(e, 2000);
        Assert.NotNull(db.Get("k"u8, 1999));
        Assert.Null(db.Get("k"u8, 2000));
        Assert.Equal(0, db.Count);
        Assert.Equal(0, db.ExpiringCount);
        Assert.Equal(1, db.ExpiredKeys);
    }

    [Fact]
    public void Active_expiry_reclaims_untouched_keys()
    {
        var db = new Database(0);
        for (int i = 0; i < 10_000; i++)
        {
            var e = db.Set(Encoding.ASCII.GetBytes($"k{i}"), new RedisString(i), 0);
            db.SetExpiry(e, i < 9_000 ? 100 : 1_000_000); // 90% expire at t=100
        }

        var rnd = new Random(7);
        int total = 0;
        for (int cycle = 0; cycle < 200 && db.Count > 1000; cycle++) total += db.ActiveExpireCycle(200, rnd, TimeSpan.FromMilliseconds(50));
        // Adaptive loop keeps going while >25% of samples are expired; it should reap the vast majority.
        Assert.True(db.Count < 1500, $"only reaped down to {db.Count}");
        Assert.True(total >= 7500);
    }

    [Fact]
    public void Overwrite_clears_ttl_unless_kept()
    {
        var db = new Database(0);
        var e = db.Set("k"u8, new RedisString(1), 0);
        db.SetExpiry(e, 5000);
        db.Set("k"u8, new RedisString(2), 0, keepTtl: true);
        Assert.Equal(5000, db.Get("k"u8, 0)!.ExpiresAt);
        db.Set("k"u8, new RedisString(3), 0);
        Assert.False(db.Get("k"u8, 0)!.HasExpiry);
        Assert.Equal(0, db.ExpiringCount);
    }
}
