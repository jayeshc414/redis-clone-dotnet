# M6 – Single-threaded vs sharded executor

Machine: **4 vCPU** shared cloud VM, Ubuntu 24.04, .NET 10 Release (JIT). Load generator: `redis-benchmark
-c 50 --threads 2` on the same VM, so the client takes ~2 of the 4 cores. Script:
`benchmarks/scripts/sharding.sh <binary> 4`. Run-to-run noise on this VM is about ±25% (the same
single-thread GET P16 measured 521k in one run and 748k in another), so look at trends, not single cells.

rps; `xN` = N shards; "relaxed" = `pipeline-ordering relaxed`.

| executor | SET P1 | GET P1 | SET P16 | GET P16 | LPOS 1000-elem list P16 (CPU-bound) | MGET 4 keys, cross-shard, P1 | MGET 4 keys, `{tagged}`, P1 |
|---|---:|---:|---:|---:|---:|---:|---:|
| single thread | 57,001 | 57,001 | 399,095 | 520,562 | 199,521 | 66,600 | 72,674 |
| sharded x2 | 70,439 | 74,962 | 299,102 | 599,400 | 249,438 | 15,961 | 72,542 |
| sharded x3 | 59,808 | 70,208 | 323,450 | 544,267 | 249,314 | 14,272 | 72,568 |
| sharded x4 | 63,104 | 70,439 | 307,251 | 479,080 | 249,314 | 12,286 | 79,840 |
| sharded x2, relaxed | 66,548 | 74,925 | 352,360 | 748,129 | 307,125 | 15,359 | 66,622 |
| sharded x3, relaxed | 57,034 | 66,518 | 352,402 | 665,041 | 363,108 | 14,529 | 72,621 |
| sharded x4, relaxed | 66,563 | 66,518 | 373,878 | 598,682 | 249,376 | 10,503 | 72,674 |

An earlier run with shorter P16 runs (400k requests) showed the strict-ordering penalty more sharply:
SET P16 went from 319k (single) to 159k (x4).

## Is command execution the bottleneck? (CPU used by the shard threads)

Sampled from `/proc/<pid>/task/*/stat` for the `redis-shard-*` threads during the run:

| workload | single thread | sharded x3, relaxed |
|---|---:|---:|
| GET P16 (tiny commands) | **37%** of one core | 56% (over 3 threads) |
| LPOS over 1000-element lists P16 (CPU-heavy) | **91%** of one core, saturated | 165% (over 3 threads) |

## What the numbers say

1. **For small commands the executor isn't the bottleneck.** Even in "single" mode, socket I/O,
   parsing and reply writing already run in parallel on thread-pool threads (like Redis 6+ `io-threads`).
   The one executor thread sits at 37% under pipelined GETs. Adding shards can't speed up work that
   isn't on the critical path, which is why P1 is flat (50–75k, round-trip and syscall bound) everywhere.
2. **When execution *is* the bottleneck, sharding scales.** LPOS (a linear scan) saturates the single
   executor at 91%. Three shards in relaxed mode use 165% CPU and serve +82% (363k vs 200k). With 4 shards
   on 4 vCPUs it falls back (249k): shard threads, I/O threads and the benchmark compete for cores.
3. **Strict per-client ordering limits pipelines.** A 16-command pipeline with random keys becomes about
   12 runs over 4 shards. Runs execute one after another, each with a cross-thread hop (enqueue, wake,
   complete, resume), so strict sharding is at best on par with single-threaded for pipelined small commands.
   Relaxed mode sends all runs at once, parallelising execution and paying one wait per shard instead of
   one per run: GET P16 +44% with 2 shards.
4. **Cross-shard multi-key commands are 4–6x slower** (66k → 10–16k for a 4-key MGET). Each one pauses
   the involved shards at a barrier: wake N threads, rendezvous, run on the coordinator, release. With a
   hash tag the same MGET hits one shard at full speed, which is why Redis Cluster makes you design keys
   with `{tags}`.
