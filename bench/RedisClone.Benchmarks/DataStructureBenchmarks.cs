using System.Text;
using BenchmarkDotNet.Attributes;
using RedisClone.DataStructures;
using RedisClone.Storage;

namespace RedisClone.Benchmarks;

/// <summary>Sorted set internals vs the obvious BCL alternative (SortedSet + comparer, a red-black tree).</summary>
[MemoryDiagnoser]
public class SortedSetBenchmarks
{
    private const int N = 100_000;
    private byte[][] _members = null!;
    private double[] _scores = null!;
    private RedisSortedSet _zset = null!;
    private SortedSet<(double, string)> _bcl = null!;

    [GlobalSetup]
    public void Setup()
    {
        var rnd = new Random(1);
        _members = Enumerable.Range(0, N).Select(i => Encoding.ASCII.GetBytes($"member:{i}")).ToArray();
        _scores = Enumerable.Range(0, N).Select(_ => rnd.NextDouble() * 1000).ToArray();
        _zset = new RedisSortedSet();
        _bcl = new SortedSet<(double, string)>();
        for (int i = 0; i < N; i++)
        {
            _zset.Set(_members[i], _scores[i]);
            _bcl.Add((_scores[i], Encoding.ASCII.GetString(_members[i])));
        }
    }

    [Benchmark(Description = "Skip list: insert 100k")]
    public long SkipListInsert()
    {
        var z = new SkipList(new Random(1));
        for (int i = 0; i < N; i++) z.Insert(_scores[i], _members[i]);
        return z.Length;
    }

    [Benchmark(Description = "BCL SortedSet: insert 100k")]
    public int BclInsert()
    {
        var s = new SortedSet<(double, byte[])>(Comparer<(double, byte[])>.Create((a, b) =>
        {
            int c = a.Item1.CompareTo(b.Item1);
            return c != 0 ? c : a.Item2.AsSpan().SequenceCompareTo(b.Item2);
        }));
        for (int i = 0; i < N; i++) s.Add((_scores[i], _members[i]));
        return s.Count;
    }

    [Benchmark(Description = "ZRANK (skip list spans, O(log n))", OperationsPerInvoke = 1000)]
    public long Rank()
    {
        long sum = 0;
        for (int i = 0; i < 1000; i++) sum += _zset.List.GetRank(_scores[i * 97], _members[i * 97]);
        return sum;
    }

    [Benchmark(Description = "rank via BCL SortedSet view count (O(n))", OperationsPerInvoke = 10)]
    public long BclRank()
    {
        long sum = 0;
        for (int i = 0; i < 10; i++)
        {
            var key = (_scores[i * 97], Encoding.ASCII.GetString(_members[i * 97]));
            sum += _bcl.GetViewBetween(_bcl.Min, key).Count;
        }

        return sum;
    }

    [Benchmark(Description = "ZRANGE by rank 1000..1100")]
    public int RangeByRank()
    {
        int n = 0;
        for (var node = _zset.List.GetByRank(1000); node is not null && n < 100; node = node.Next) n++;
        return n;
    }

    [Benchmark(Description = "ZRANGEBYSCORE 500..501")]
    public int RangeByScore()
    {
        var r = new ScoreRange(500, false, 501, false);
        int n = 0;
        for (var node = _zset.List.FirstInRange(r); node is not null && r.BelowMax(node.Score); node = node.Next) n++;
        return n;
    }
}

/// <summary>Keyspace hash table vs Dictionary; span lookups must not allocate.</summary>
[MemoryDiagnoser]
public class KeyspaceBenchmarks
{
    private const int N = 1_000_000;
    private KeyTable _table = null!;
    private Dictionary<byte[], RedisEntry> _dict = null!;
    private byte[][] _keys = null!;

    [GlobalSetup]
    public void Setup()
    {
        _keys = Enumerable.Range(0, N).Select(i => Encoding.ASCII.GetBytes($"key:{i:D10}")).ToArray();
        _table = new KeyTable();
        _dict = new Dictionary<byte[], RedisEntry>(ByteArrayComparer.Instance);
        foreach (var k in _keys)
        {
            var e = new RedisEntry(k, new RedisString(1));
            _table.Add(e);
            _dict[k] = e;
        }

        while (_table.IsRehashing) _table.RehashStep(10_000);
    }

    [Benchmark(Description = "KeyTable.Find (span)", OperationsPerInvoke = 1000)]
    public int KeyTableFind()
    {
        int found = 0;
        Span<byte> probe = stackalloc byte[14];
        for (int i = 0; i < 1000; i++)
        {
            _keys[i * 997].CopyTo(probe);
            if (_table.Find(probe) is not null) found++;
        }

        return found;
    }

    [Benchmark(Description = "Dictionary alternate lookup (span)", OperationsPerInvoke = 1000)]
    public int DictionaryFind()
    {
        var lookup = _dict.GetAlternateLookup<ReadOnlySpan<byte>>();
        int found = 0;
        Span<byte> probe = stackalloc byte[14];
        for (int i = 0; i < 1000; i++)
        {
            _keys[i * 997].CopyTo(probe);
            if (lookup.ContainsKey(probe)) found++;
        }

        return found;
    }
}

/// <summary>
/// Not a BenchmarkDotNet benchmark: measures the *worst* single insert while growing a table to N keys,
/// i.e. the resize pause a client would see as tail latency. Run with: dotnet run -c Release -- resize-pause
/// </summary>
public static class ResizePauseProbe
{
    public static void Run(int n = 2_000_000)
    {
        var keys = Enumerable.Range(0, n).Select(i => Encoding.ASCII.GetBytes($"key:{i:D10}")).ToArray();
        var values = keys.Select(k => new RedisEntry(k, new RedisString(1))).ToArray();
        for (int round = 0; round < 3; round++)
        {
            GC.Collect();
            var table = new KeyTable();
            var (tableWorst, tableTotal) = Measure(n, i => table.Add(new RedisEntry(keys[i], values[i].Value)));
            GC.Collect();
            var d = new Dictionary<byte[], RedisEntry>(ByteArrayComparer.Instance);
            var (dictWorst, dictTotal) = Measure(n, i => d[keys[i]] = values[i]);
            Console.WriteLine($"round {round}: KeyTable worst insert {tableWorst,8:F1} µs (total {tableTotal,6:F0} ms) | Dictionary worst insert {dictWorst,8:F1} µs (total {dictTotal,6:F0} ms)");
        }
    }

    private static (double WorstMicros, double TotalMs) Measure(int n, Action<int> add)
    {
        long worst = 0;
        long start = System.Diagnostics.Stopwatch.GetTimestamp();
        for (int i = 0; i < n; i++)
        {
            long t = System.Diagnostics.Stopwatch.GetTimestamp();
            add(i);
            long dt = System.Diagnostics.Stopwatch.GetTimestamp() - t;
            if (dt > worst) worst = dt;
        }

        double f = System.Diagnostics.Stopwatch.Frequency;
        return (worst * 1e6 / f, (System.Diagnostics.Stopwatch.GetTimestamp() - start) * 1e3 / f);
    }
}

[MemoryDiagnoser]
public class ListBenchmarks
{
    private readonly byte[] _v = new byte[16];

    [Benchmark(Description = "Deque: push 10k + LINDEX middle", Baseline = true)]
    public byte[] Deque()
    {
        var d = new Deque<byte[]>();
        for (int i = 0; i < 10_000; i++) d.PushBack(_v);
        byte[] x = null!;
        for (int i = 0; i < 100; i++) x = d[5000];
        return x;
    }

    [Benchmark(Description = "LinkedList: push 10k + index middle")]
    public byte[] Linked()
    {
        var l = new LinkedList<byte[]>();
        for (int i = 0; i < 10_000; i++) l.AddLast(_v);
        byte[] x = null!;
        for (int i = 0; i < 100; i++) x = l.Skip(5000).First();
        return x;
    }
}
