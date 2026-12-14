using System.Text;
using RedisClone.DataStructures;
using RedisClone.Storage;

namespace RedisClone.Tests.DataStructures;

public class SkipListTests
{
    private static byte[] M(int i) => Encoding.ASCII.GetBytes($"m{i:D5}");

    /// <summary>Reference model: a sorted list of (score, member) using the same ordering.</summary>
    private static List<(double Score, string Member)> Model(Dictionary<string, double> d) =>
        d.Select(kv => (kv.Value, kv.Key)).OrderBy(x => x.Value).ThenBy(x => x.Key, StringComparer.Ordinal).ToList();

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public void Random_operations_match_reference_model(int seed)
    {
        var rnd = new Random(seed);
        var z = new RedisSortedSet();
        var model = new Dictionary<string, double>();
        for (int op = 0; op < 5000; op++)
        {
            int id = rnd.Next(300);
            string m = $"m{id:D5}";
            // Few distinct scores so ties (ordering by member) are exercised heavily.
            double score = rnd.Next(20);
            switch (rnd.Next(3))
            {
                case 0:
                case 1:
                    z.Set(Encoding.ASCII.GetBytes(m), score);
                    model[m] = score;
                    break;
                default:
                    Assert.Equal(model.Remove(m), z.Remove(Encoding.ASCII.GetBytes(m)));
                    break;
            }

            if (op % 500 == 0) z.List.Validate();
        }

        z.List.Validate();
        var expected = Model(model);
        var actual = new List<(double, string)>();
        for (var n = z.List.First; n is not null; n = n.Next) actual.Add((n.Score, Encoding.ASCII.GetString(n.Member)));
        Assert.Equal(expected, actual);

        // Rank and by-rank agree with the model everywhere.
        for (int i = 0; i < expected.Count; i++)
        {
            var (s, m) = expected[i];
            Assert.Equal(i + 1, z.List.GetRank(s, Encoding.ASCII.GetBytes(m)));
            Assert.Equal(m, Encoding.ASCII.GetString(z.List.GetByRank(i + 1)!.Member));
        }

        Assert.Equal(0, z.List.GetRank(999, "nope"u8.ToArray()));
        Assert.Null(z.List.GetByRank(expected.Count + 1));
    }

    [Fact]
    public void Score_ranges_respect_exclusive_bounds()
    {
        var list = new SkipList(new Random(1));
        for (int i = 0; i < 10; i++) list.Insert(i, M(i));
        Assert.Equal(3, list.FirstInRange(new ScoreRange(3, false, 6, false))!.Score);
        Assert.Equal(4, list.FirstInRange(new ScoreRange(3, true, 6, false))!.Score);
        Assert.Equal(6, list.LastInRange(new ScoreRange(3, false, 6, false))!.Score);
        Assert.Equal(5, list.LastInRange(new ScoreRange(3, false, 6, true))!.Score);
        Assert.Null(list.FirstInRange(new ScoreRange(20, false, 30, false)));
        Assert.Null(list.FirstInRange(new ScoreRange(5, true, 5, false)));
        Assert.Equal(0, list.FirstInRange(new ScoreRange(double.NegativeInfinity, false, double.PositiveInfinity, false))!.Score);
    }

    [Fact]
    public void Update_score_in_place_or_move()
    {
        var list = new SkipList(new Random(1));
        for (int i = 0; i < 10; i++) list.Insert(i * 10, M(i));
        var n = list.UpdateScore(50, M(5), 52); // stays between 40 and 60: in place
        Assert.Equal(52, n.Score);
        list.UpdateScore(52, M(5), 1000); // moves to the end
        Assert.Equal(M(5), list.Last!.Member);
        list.Validate();
    }

    [Fact]
    public void Levels_are_logarithmic()
    {
        var list = new SkipList(new Random(42));
        for (int i = 0; i < 100_000; i++) list.Insert(i, M(i));
        // Expected max level for p=1/4 and n=1e5 is ~log4(n) ≈ 8.3; allow slack.
        Assert.InRange(list.Level, 5, 16);
    }
}

public class DequeTests
{
    [Fact]
    public void Random_operations_match_list_model()
    {
        var rnd = new Random(5);
        var d = new Deque<int>();
        var model = new List<int>();
        for (int op = 0; op < 20_000; op++)
        {
            int v = rnd.Next();
            switch (rnd.Next(7))
            {
                case 0: d.PushFront(v); model.Insert(0, v); break;
                case 1: d.PushBack(v); model.Add(v); break;
                case 2 when model.Count > 0: Assert.Equal(model[0], d.PopFront()); model.RemoveAt(0); break;
                case 3 when model.Count > 0: Assert.Equal(model[^1], d.PopBack()); model.RemoveAt(model.Count - 1); break;
                case 4:
                    int at = rnd.Next(model.Count + 1);
                    d.Insert(at, v);
                    model.Insert(at, v);
                    break;
                case 5 when model.Count > 0:
                    int rm = rnd.Next(model.Count);
                    d.RemoveAt(rm);
                    model.RemoveAt(rm);
                    break;
                case 6 when model.Count > 0:
                    int idx = rnd.Next(model.Count);
                    Assert.Equal(model[idx], d[idx]);
                    break;
            }

            Assert.Equal(model.Count, d.Count);
        }

        Assert.Equal(model, d.Enumerate());
    }

    [Fact]
    public void Trim_and_wraparound()
    {
        var d = new Deque<int>(4);
        for (int i = 0; i < 3; i++) d.PushBack(i);
        d.PopFront();
        d.PushBack(3);
        d.PushBack(4); // wraps around the ring
        Assert.Equal([1, 2, 3, 4], d.Enumerate());
        d.Trim(1, 2);
        Assert.Equal([2, 3], d.Enumerate());
        d.Trim(5, 6);
        Assert.Equal(0, d.Count);
    }
}
