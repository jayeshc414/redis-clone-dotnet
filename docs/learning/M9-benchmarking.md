# M9 – Benchmarking against Redis, honestly

## What was built

* `benchmarks/scripts/vs-redis.sh`: runs **real Redis (7.4, official image)** and **redis-clone
  (our 26 MB image)** in Docker with host networking. Each server is pinned to the same CPUs
  (`--cpuset-cpus`), and `redis-benchmark` runs pinned to *other* CPUs (`taskset`). 15 command types,
  pipeline depth 1 and 16, throughput plus p50/p99 latency, then memory for 1M keys in a fresh container.
  `vs-redis-report.py` turns the CSVs into the tables in
  [`benchmarks/results/m9-vs-redis.md`](../../benchmarks/results/m9-vs-redis.md).
* Configurations: both servers on **1 core** (apples to apples: Redis' design point), then on
  **2 cores**: Redis with `io-threads 2` against redis-clone single-threaded (thread-pool I/O already
  runs beside the executor) and sharded ×2 (relaxed ordering).
* The architecture overview ([`docs/ARCHITECTURE.md`](../ARCHITECTURE.md)) and the README with results.

## Key concepts

### What a benchmark measures is the bottleneck, not "speed"
Every number in a table is limited by *something*: the server's command execution, its network path,
the kernel's loopback, the client, or the CPU the client and server share. Before believing a number,
ask what was saturated. In M6 the single executor thread was only 37% busy at 520k GET/s, so the limit
was the network path, not execution. That's why sharding didn't help simple GETs.

### Pinning and isolation
On one machine, client and server compete for CPU. Unpinned, the OS may run `redis-benchmark`'s
threads on the server's core, and the result measures the scheduler. Pinning the server to cores
0(–1) and the client to 2–3 makes the server's CPU budget explicit and identical for both servers.
Docker's `--cpuset-cpus` restricts *every* thread of the process, including .NET's thread pool, GC
and timer threads. A fair "1 core" comparison for a runtime with helper threads.

### Pipelining changes what you measure
* **P1** (one request per round trip per connection): dominated by syscalls and wake-ups per request.
  Both servers pay the same kernel costs; differences come from per-request overhead (wake-ups, thread
  hops between I/O and executor threads).
* **P16**: per-request kernel cost is amortised over 16 commands, so execution and parsing efficiency
  show. Our design adds a thread hop per *batch* (I/O thread → executor → I/O thread), cheap at P16 and
  significant at P1.

### Latency percentiles and coordinated omission
`redis-benchmark` is a *closed-loop* client: each connection sends the next request only after the
previous reply. If the server stalls for 500 ms (a GC pause), every connection stalls with it and
*doesn't send* the requests it would have sent. The stall shows up as one slow sample per connection
instead of the thousands of requests that would have waited in an open-loop (real traffic) world. This
is **coordinated omission**: p99 from a closed-loop tool understates tail latency under pauses. An
open-loop tool (wrk2-style, memtier with a fixed rate) is needed to measure tail latency under real load.

### Warm-up, JIT, GC and noise
* Native AOT removes JIT warm-up (no tiering), which keeps the first seconds comparable.
* The GC is part of the result: throughput includes GC time, and pauses widen p99/max. A benchmark
  that inserts new keys (SET with `-r`) promotes objects and triggers gen1/gen2 work. A benchmark
  that overwrites existing keys mostly doesn't.
* This VM is noisy (±25–30% run to run on identical commands). Single runs prove little. Look at
  ratios measured back to back, repeat runs, and don't celebrate (or fix) differences under ~20%.

### Memory per key
`DEBUG POPULATE 1000000` in a **fresh** process, then container memory (cgroup) minus the fresh idle
figure. Measuring after a benchmark is wrong for a GC'd runtime: the heap stays expanded after
`FLUSHALL`, and the next population reuses it, so the difference looks tiny.

## What could break in production (benchmark edition)

* **Benchmarking on loopback** hides network latency and NIC interrupt costs: real deployments have
  10–100× the round-trip time, which makes pipelining and batching far more important than raw ops/s.
* **Ignoring the tail.** A server with 10% higher throughput and a 1 s GC pause every minute is worse
  for most services. Measure p99/p999 with an open-loop load generator at a realistic fixed rate.
* **Benchmark keyspace too small**: `-r 100000` fits in CPU caches. Production keyspaces don't, so
  cache misses in the hash table dominate.
* **Container limits**: a `--memory` limit below what the GC expects (it sizes itself from the
  cgroup) causes either more frequent GCs or OOM kills. Set `GCHeapHardLimit` or leave headroom.
* **Comparing different durability settings** (AOF on vs off, fsync policy) is comparing different
  products. Hold durability constant, as these benchmarks do (no persistence on either side).

## Quiz

1. Why pin client and server to different CPUs, and why is `--cpuset-cpus` fairer to a .NET server
   than counting "server threads"?
2. Why does pipelining narrow (or widen) the gap between two servers?
3. What's coordinated omission, and why does it make `redis-benchmark`'s p99 optimistic?
4. Why is "memory after FLUSHALL" a misleading baseline for a garbage-collected server?
5. M6 showed the executor thread at 37% CPU while GET throughput didn't improve with more shards.
   What does that tell you, and where would you look next?
6. Your benchmark shows +8% over the baseline on a VM with ±25% noise. What do you conclude, and how
   would you make the result trustworthy?
7. Why can a design with higher throughput still be the wrong choice for a latency-sensitive service?

<details><summary>Answers</summary>

1. So they don't steal each other's cycles and the server's CPU budget is explicit and identical. The
   cpuset constrains every thread of the process (thread pool I/O, GC, timers), so a "1 core" .NET
   server really gets one core in total, exactly like single-threaded Redis.
2. Pipelining amortises per-round-trip costs (syscalls, wake-ups, thread hops) over many commands. If
   a server's overhead is mostly per round trip (our I/O → executor hop), pipelining hides it and the
   gap narrows. If it's per command (allocation, hashing), the gap stays or widens.
3. A closed-loop client waits for each reply before sending more. During a server stall it stops
   sending, so the requests that would have queued up never get measured. Only one slow sample per
   connection is recorded. Fix: open-loop load at a fixed rate, measuring from the intended send time.
4. The GC keeps the heap it grew (segments/regions are not returned immediately), so "idle" after
   FLUSHALL includes a large free heap, and repopulating reuses it. Measure from a fresh process.
5. Execution isn't the bottleneck: the network path is (syscalls, wake-ups, the client, loopback). Look
   at I/O thread CPU, context switches, syscalls per request, and the client's own CPU.
6. Nothing yet: +8% is inside the noise. Repeat interleaved runs (A, B, A, B…), report the median and
   spread, pin CPUs, and use a quieter machine or more iterations.
7. Throughput is an average. Tail latency (GC pauses, rehash pauses, fsync stalls) decides user-visible
   latency and timeouts, and a design that's faster on average can have far worse p99/p999.
</details>
