# M9 – redis-clone vs Redis 7.4, both in Docker

**Setup.** 4 vCPU shared cloud VM (Xeon 2.3 GHz), Docker 29, host networking. Servers in containers
pinned with `--cpuset-cpus` (every thread of the process, .NET's thread pool and GC included, gets only
those CPUs). `redis-benchmark` 7.0 pinned to the other CPUs with `taskset -c 2-3`, `-c 50 --threads 2
-r 100000`, 300k requests at P1 and 2M at P16, default 3-byte values. No persistence on either side.
redis-clone: the 26 MB Native AOT image (`Dockerfile`). Redis: the official `redis:7.4` image.
Reproduce with `benchmarks/scripts/vs-redis.sh`; raw CSVs are in [`raw/`](raw). One run per
configuration on a noisy VM (±25% run to run), so read ratios as ±0.2.

#### 1 core (server pinned to CPU 0), pipeline 1

| command | Redis rps | p50 / p99 ms | clone 1core rps | vs Redis | p50 / p99 ms |
|---|---:|---:|---:|---:|---:|
| PING_INLINE | 171k | 0.23 / 0.55 | 75k | 0.44x | 0.57 / 1.32 |
| SET | 150k | 0.26 / 0.60 | 80k | 0.53x | 0.43 / 1.28 |
| GET | 150k | 0.29 / 0.64 | 86k | 0.57x | 0.38 / 1.27 |
| INCR | 133k | 0.29 / 0.66 | 86k | 0.64x | 0.41 / 1.35 |
| LPUSH | 200k | 0.21 / 0.50 | 86k | 0.43x | 0.45 / 1.21 |
| RPUSH | 171k | 0.25 / 0.55 | 80k | 0.47x | 0.47 / 1.25 |
| LPOP | 171k | 0.23 / 0.60 | 86k | 0.50x | 0.42 / 1.23 |
| RPOP | 200k | 0.21 / 0.46 | 92k | 0.46x | 0.41 / 1.25 |
| SADD | 171k | 0.23 / 0.56 | 92k | 0.54x | 0.41 / 1.28 |
| HSET | 171k | 0.25 / 0.54 | 80k | 0.47x | 0.42 / 1.38 |
| SPOP | 171k | 0.24 / 0.53 | 86k | 0.50x | 0.40 / 1.22 |
| ZADD | 120k | 0.34 / 0.73 | 60k | 0.50x | 0.61 / 1.59 |
| ZPOPMIN | 171k | 0.23 / 0.49 | 86k | 0.50x | 0.45 / 1.23 |
| LRANGE_100 | 120k | 0.33 / 0.74 | 75k | 0.62x | 0.53 / 1.29 |
| MSET | 92k | 0.48 / 0.86 | 50k | 0.54x | 0.68 / 3.81 |

#### 1 core (server pinned to CPU 0), pipeline 16

| command | Redis rps | p50 / p99 ms | clone 1core rps | vs Redis | p50 / p99 ms |
|---|---:|---:|---:|---:|---:|
| PING_INLINE | 1600k | 0.41 / 0.70 | 1000k | 0.62x | 0.55 / 1.42 |
| SET | 888k | 0.85 / 1.19 | 499k | 0.56x | 1.05 / 4.03 |
| GET | 1000k | 0.74 / 1.08 | 666k | 0.67x | 0.98 / 1.81 |
| INCR | 999k | 0.71 / 1.42 | 727k | 0.73x | 0.90 / 1.82 |
| LPUSH | 1332k | 0.50 / 0.85 | 799k | 0.60x | 0.68 / 3.92 |
| RPUSH | 1142k | 0.56 / 1.09 | 888k | 0.78x | 0.63 / 3.65 |
| LPOP | 1142k | 0.56 / 0.97 | 999k | 0.87x | 0.56 / 1.46 |
| RPOP | 1332k | 0.54 / 0.92 | 1000k | 0.75x | 0.56 / 1.79 |
| SADD | 999k | 0.70 / 1.09 | 857k | 0.86x | 0.82 / 1.45 |
| HSET | 888k | 0.81 / 1.74 | 666k | 0.75x | 0.98 / 1.83 |
| SPOP | 1599k | 0.38 / 1.08 | 888k | 0.56x | 0.61 / 3.62 |
| ZADD | 444k | 1.83 / 2.42 | 166k | 0.38x | 4.02 / 8.07 |
| ZPOPMIN | 1599k | 0.35 / 1.04 | 888k | 0.56x | 0.64 / 1.66 |
| LRANGE_100 | 307k | 2.12 / 3.35 | 421k | 1.37x | 1.29 / 2.15 |
| MSET | 190k | 4.21 / 5.74 | 266k | 1.40x | 2.25 / 7.45 |

#### 2 cores (Redis with 2 I/O threads), pipeline 1

| command | Redis rps | p50 / p99 ms | clone 2core-single rps | vs Redis | p50 / p99 ms | clone 2core-sharded rps | vs Redis | p50 / p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| PING_INLINE | 300k | 0.10 / 0.32 | 92k | 0.31x | 0.45 / 1.17 | 92k | 0.31x | 0.41 / 1.21 |
| SET | 200k | 0.17 / 0.45 | 92k | 0.46x | 0.45 / 1.16 | 92k | 0.46x | 0.47 / 1.16 |
| GET | 200k | 0.17 / 0.45 | 100k | 0.50x | 0.42 / 1.19 | 109k | 0.55x | 0.38 / 1.00 |
| INCR | 200k | 0.17 / 0.43 | 100k | 0.50x | 0.41 / 1.09 | 100k | 0.50x | 0.41 / 1.01 |
| LPUSH | 171k | 0.21 / 0.50 | 120k | 0.70x | 0.34 / 1.00 | 120k | 0.70x | 0.37 / 0.85 |
| RPUSH | 240k | 0.13 / 0.43 | 100k | 0.42x | 0.45 / 1.05 | 92k | 0.38x | 0.47 / 1.18 |
| LPOP | 240k | 0.16 / 0.41 | 109k | 0.45x | 0.39 / 1.01 | 109k | 0.45x | 0.39 / 0.88 |
| RPOP | 240k | 0.17 / 0.38 | 109k | 0.45x | 0.38 / 1.10 | 109k | 0.45x | 0.38 / 0.93 |
| SADD | 200k | 0.17 / 0.44 | 100k | 0.50x | 0.46 / 0.99 | 92k | 0.46x | 0.48 / 1.05 |
| HSET | 200k | 0.19 / 0.47 | 100k | 0.50x | 0.42 / 1.06 | 92k | 0.46x | 0.49 / 1.05 |
| SPOP | 171k | 0.21 / 0.46 | 109k | 0.64x | 0.34 / 0.91 | 100k | 0.58x | 0.43 / 1.06 |
| ZADD | 109k | 0.36 / 0.61 | 80k | 0.73x | 0.57 / 0.89 | 80k | 0.73x | 0.54 / 1.01 |
| ZPOPMIN | 171k | 0.23 / 0.48 | 100k | 0.58x | 0.42 / 1.29 | 100k | 0.58x | 0.41 / 1.11 |
| LRANGE_100 | 150k | 0.29 / 0.62 | 120k | 0.80x | 0.29 / 0.69 | 109k | 0.73x | 0.40 / 0.78 |
| MSET | 120k | 0.34 / 0.62 | 71k | 0.59x | 0.57 / 1.33 | 22k | 0.18x | 2.13 / 3.25 |

#### 2 cores (Redis with 2 I/O threads), pipeline 16

| command | Redis rps | p50 / p99 ms | clone 2core-single rps | vs Redis | p50 / p99 ms | clone 2core-sharded rps | vs Redis | p50 / p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| PING_INLINE | 1998k | 0.33 / 0.50 | 1332k | 0.67x | 0.55 / 1.01 | 1333k | 0.67x | 0.46 / 1.29 |
| SET | 1142k | 0.55 / 1.05 | 614k | 0.54x | 0.91 / 2.05 | 666k | 0.58x | 0.81 / 1.91 |
| GET | 999k | 0.64 / 0.91 | 888k | 0.89x | 0.81 / 1.36 | 999k | 1.00x | 0.69 / 1.25 |
| INCR | 999k | 0.58 / 1.12 | 1000k | 1.00x | 0.73 / 1.15 | 799k | 0.80x | 0.81 / 1.43 |
| LPUSH | 1332k | 0.43 / 0.66 | 1332k | 1.00x | 0.49 / 1.07 | 1000k | 0.75x | 0.65 / 1.40 |
| RPUSH | 1332k | 0.45 / 0.73 | 1333k | 1.00x | 0.49 / 0.90 | 999k | 0.75x | 0.58 / 1.03 |
| LPOP | 1332k | 0.48 / 0.92 | 1600k | 1.20x | 0.46 / 0.69 | 1332k | 1.00x | 0.54 / 0.83 |
| RPOP | 1332k | 0.45 / 0.73 | 1332k | 1.00x | 0.47 / 0.92 | 1142k | 0.86x | 0.62 / 1.22 |
| SADD | 1142k | 0.57 / 0.82 | 1000k | 0.88x | 0.67 / 1.09 | 888k | 0.78x | 0.81 / 1.33 |
| HSET | 999k | 0.64 / 0.91 | 1000k | 1.00x | 0.69 / 1.14 | 888k | 0.89x | 0.78 / 1.35 |
| SPOP | 2000k | 0.34 / 1.01 | 1332k | 0.67x | 0.46 / 1.12 | 1142k | 0.57x | 0.52 / 1.58 |
| ZADD | 347k | 2.26 / 2.75 | 258k | 0.74x | 2.95 / 5.75 | 195k | 0.56x | 4.00 / 5.73 |
| ZPOPMIN | 1599k | 0.37 / 1.09 | 1332k | 0.83x | 0.46 / 1.15 | 999k | 0.62x | 0.65 / 1.67 |
| LRANGE_100 | 307k | 1.95 / 3.21 | 470k | 1.53x | 0.81 / 1.66 | 420k | 1.37x | 0.94 / 1.53 |
| MSET | 296k | 2.32 / 4.32 | 363k | 1.23x | 1.48 / 3.84 | 22k | 0.07x | 35.71 / 164.99 |

#### Memory (container cgroup usage)

| server | idle MB | 1M keys (16-byte values) MB | bytes per key |
|---|---:|---:|---:|
| redis-1core | 3 | 93 | 94 |
| clone-1core | 2 | 253 | 263 |
| redis-2core-io-threads | 4 | 93 | 94 |
| clone-2core-single | 2 | 286 | 297 |
| clone-2core-sharded | 3 | 286 | 297 |

(Bytes per key = (memory with 1M keys − idle) / 1M, both measured in a fresh container.)

## What the numbers say

**1. Pipelined, on equal cores, the single-threaded clone is close to Redis.** With 2 cores at P16,
INCR, LPUSH, RPUSH, RPOP and HSET match Redis, LPOP is 1.2× faster, GET is 0.89×, and SET is 0.54×.
Pipelining amortises the per-round-trip costs, so this is where per-command efficiency shows: the
zero-copy parser, span-keyed lookups and the pooled writer hold up against C.

**2. Unpipelined (P1) we're at ~0.5×, and that's architectural.** Redis does read → parse → execute →
write on one thread. redis-clone does the network I/O on thread-pool threads and the execution on a
dedicated executor thread, so every round trip costs two cross-thread hand-offs (queue + wake-up +
completion). On one core those hand-offs are context switches; on two, Redis' I/O threads widen the gap
(Redis 200k vs our ~100k). The design pays for itself when execution is the bottleneck (M6: parsing runs
in parallel with execution, and CPU-heavy commands scale with shards). On small P1 commands it's
overhead. Running whole batches inline on the I/O thread when the executor is idle would remove it,
at the cost of the clean "one owner thread" model.

**3. Where we're faster: LRANGE_100 (1.4–1.5×) and MSET (1.2–1.4×, single executor).** LRANGE replies
straight from a contiguous ring buffer through a pooled writer. Redis walks quicklist/listpack nodes and
decodes each entry. MSET hasn't been profiled; a plausible reason is that one 10-key command gives the
executor a long run of cheap inserts per round trip, where our per-request overhead matters least.

**4. Where we're slower: ZADD (0.38–0.74×) and SET (~0.55×).** ZADD: the skip list was 2.6× slower
to insert than a red-black tree in M3 (pointer chasing plus a node allocation per member). Redis uses a
listpack for small sorted sets and a highly tuned skip list. SET: every new key allocates 3–4 objects
(entry, key array, value object, value array). Allocation itself is cheap, but promoting them through
the GC generations isn't (see the GC-pause findings in M8).

**5. Memory: ~2.8–3.2× Redis per key** (263–297 vs 94 bytes for a 16-byte key and value). Per key,
redis-clone holds an `RedisEntry` object, a `byte[]` key, a `RedisString` and a `byte[]` value (each
object has 16 bytes of header and the arrays a length), plus a bucket slot and the GC's headroom.
Redis packs the key into one SDS allocation and embeds short strings in the object (`embstr`). The fix
would be a slab or arena layout (keys and small values in large pooled byte arrays, entries as structs
indexed by int), which would also remove most GC tracing. That's the next big project.

**6. Sharding on 2 cores doesn't pay off for these commands.** Two shard threads plus the I/O threads
compete for two cores, and these commands are too cheap for execution to be the bottleneck (M6: the
single executor thread was 37% busy at 520k GET/s). Cross-shard **MSET with 10 random keys** collapses
to 22k/s: every call pauses both shards at an ordered barrier. That's the coordination cost M6
documented, and why Redis Cluster rejects such commands (`CROSSSLOT`) unless keys share a hash tag.

**7. Latency.** p50 tracks throughput. p99 is 1.5–4× Redis' at P16 under write-heavy tests (SET, LPUSH,
ZADD), where gen0/gen1 collections pause the executor. `redis-benchmark` is closed-loop, so these
percentiles understate the effect of pauses (coordinated omission, see the M9 learning note).
