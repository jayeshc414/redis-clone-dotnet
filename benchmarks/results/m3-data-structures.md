# M3 – Data structures (BenchmarkDotNet ShortRun, 4 vCPU Xeon 2.3 GHz, .NET 10)

## Sorted set: skip list vs BCL `SortedSet<T>` (red-black tree), 100k members

| Method                                     | Mean             | Allocated |
|------------------------------------------- |-----------------:|----------:|
| Skip list: insert 100k                     | 106.6 ms         | 9.3 MB    |
| BCL SortedSet: insert 100k                 |  40.3 ms         | 5.6 MB    |
| ZRANK (skip list spans, O(log n))          |   1.07 µs        | -         |
| rank via BCL SortedSet view count (O(n))   | 2,975 µs         | 698 B     |
| ZRANGE by rank 1000..1100                  |   0.46 µs        | -         |
| ZRANGEBYSCORE 500..501 (≈100 hits)         |   0.77 µs        | -         |

Before merging `Forward[]` and `Span[]` into one `Link[]` per node, inserting 100k allocated 12.5 MB
(3 objects per node); after: 9.3 MB (2 per node). Inserts remain ~2.6x slower than the tree because
every hop chases two pointers (node → level array → next node) – the price for O(log n) rank queries,
which are ~2,800x faster than anything the BCL tree offers.

## Keyspace lookups, 1M keys (zero allocation)

| Method                              | Mean     | Allocated |
|------------------------------------ |---------:|----------:|
| KeyTable.Find (span)                | 72 ns    | -         |
| Dictionary alternate lookup (span)  | 66 ns    | -         |

## Resize pause: worst single insert while growing to 2M keys (`dotnet run -c Release -- resize-pause`)

```
round 0: KeyTable worst insert   3470.4 µs (total   1120 ms) | Dictionary worst insert  48692.9 µs (total    722 ms)
round 1: KeyTable worst insert   2020.0 µs (total    790 ms) | Dictionary worst insert  45601.6 µs (total    719 ms)
round 2: KeyTable worst insert   1620.9 µs (total    788 ms) | Dictionary worst insert  40018.4 µs (total    692 ms)
```

Incremental rehashing trades ~10% total throughput for a 15–25x smaller worst-case pause. The
residual 1.6–3.5 ms is allocating and zeroing the new 2M-bucket array (16 MB, LOH); Redis pays the
same for its `calloc`.

## Lists: ring-buffer deque vs LinkedList

| Method                              | Mean      | Allocated |
|------------------------------------ |----------:|----------:|
| Deque: push 10k + 100x LINDEX mid   |  69 µs    | 256 KB    |
| LinkedList: push 10k + 100x index   | 961 µs    | 474 KB    |
