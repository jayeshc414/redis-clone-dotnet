# M5 – Persistence measurements

Machine: 4 vCPU cloud VM (shared, noisy), Ubuntu 24.04, local SSD-backed disk, .NET 10 Release (JIT).
Script: `benchmarks/scripts/persistence.sh <binary> 1000000`.

## Snapshots, 1,000,000 string keys (16-byte values, `DEBUG POPULATE`)

| Operation | Result |
|---|---|
| BGSAVE capture pause (executor blocked) | 230–400 ms (first cut, 80-byte entries, iterator) |
| BGSAVE capture pause after slimming (32-byte entries, pre-sized lists, direct bucket walk) | 120–160 ms |
| BGSAVE background serialise + fsync + rename | 300–400 ms (clients keep running) |
| SAVE (blocking, capture + write) | ~470 ms |
| Snapshot file size | 28.9 MB (~29 bytes/key) |
| BGREWRITEAOF (capture pause / total) | 121 ms / 213 ms |
| Restart: load 1M keys from AOF base + incr | ~1.0–1.3 s |

The capture is the cost of not having `fork()`. Redis forks: the pause is a page-table copy (roughly
10–20 ms per GB), and copy-on-write isolates the child afterwards. We walk ~1M heap objects, about 3 cache
misses per key, at ~120–160 ns/key. The alternatives and their trade-offs are in
`docs/learning/M5-persistence.md`.

## AOF: SET throughput by fsync policy

`redis-benchmark -t set -c 50 -n 200000 -r 100000 -d 16`, rps. Two runs each; the VM's noise is ±30%.

| appendonly / appendfsync | P=1 | P=16 |
|---|---:|---:|
| off | 36k–77k | 448k–694k |
| yes / no | 51k–59k | 380k–621k |
| yes / everysec | 53k–67k | 455k–775k |
| yes / always, fsync per client batch (first cut) | 9.6k | 78k |
| yes / always, **group commit** (one fsync per executor turn, up to 256 batches) | 27k–48k | 258k–304k |

Takeaways:
* `no` and `everysec` are within noise of AOF-off. Each turn costs one `pwrite` into the page cache, and
  `everysec` moves the fsync to a background thread.
* `always` used to cost one fsync, about 100 µs, per *client batch*. Group commit makes it one fsync per
  *executor turn*: run every queued batch, write and fsync once, then release all their replies. That's
  3–5x faster. It's the same idea as database group commit and Redis' `beforeSleep`. Grouping is only
  turned on when an fsync is pending. Without one, holding replies until the end of the group hurt
  pipelining more than the saved `pwrite` calls helped.
