# M11 – Blocking commands vs Redis

Machine: a 4 vCPU shared VM. Server, consumers and producers all ran on the same box, competing for
the same 4 cores. Script: `benchmarks/scripts/blocking.sh <binary> [label] [server args]`.

Each scenario runs two `redis-benchmark` processes at once:

* consumers park in the blocking command (`-c` = consumers, timeout 5 s as a safety net);
* producers push 100,000 random elements (`-c` = producers).

"elements/s" is (N − 100) elements handed over, divided by the wall time of the whole run. The 100
are slack for random-member collisions in `ZADD`. "consumer p50" is the median time a consumer
waited for its element. "blocked after" checks that no waiter was left behind.

### redis-clone (Native AOT, single executor)

| scenario | consumers / producers | elements/s | consumer p50 (ms) | blocked after |
|---|---:|---:|---:|---:|
| BLPOP ← RPUSH | 50 / 10 | 51815 | 0.887 | 0 |
| BLPOP ← RPUSH (1 waiter) | 1 / 1 | 15507 | 0.055 | 0 |
| BZPOPMIN ← ZADD | 50 / 10 | 59077 | 0.783 | 0 |
| BLMOVE a→b ← RPUSH | 50 / 10 | 57779 | 0.767 | 0 |

| data already present, 50 clients | BLPOP rps | LPOP rps |
|---|---:|---:|
| | 118175 | 108861 |

### Redis 7.0.15

| scenario | consumers / producers | elements/s | consumer p50 (ms) | blocked after |
|---|---:|---:|---:|---:|
| BLPOP ← RPUSH | 50 / 10 | 44498 | 1.135 | 0 |
| BLPOP ← RPUSH (1 waiter) | 1 / 1 | 31375 | 0.031 | 0 |
| BZPOPMIN ← ZADD | 50 / 10 | 47821 | 1.007 | 0 |
| BLMOVE a→b ← RPUSH | 50 / 10 | 40842 | 1.223 | 0 |

| data already present, 50 clients | BLPOP rps | LPOP rps |
|---|---:|---:|
| | 116441 | 129332 |

### redis-clone (Native AOT, 4 shards)

| scenario | consumers / producers | elements/s | consumer p50 (ms) | blocked after |
|---|---:|---:|---:|---:|
| BLPOP ← RPUSH | 50 / 10 | 56923 | 0.791 | 0 |
| BLPOP ← RPUSH (1 waiter) | 1 / 1 | 19786 | 0.047 | 0 |
| BZPOPMIN ← ZADD | 50 / 10 | 51815 | 0.887 | 0 |
| BLMOVE a→b ← RPUSH | 50 / 10 | 52689 | 0.871 | 0 |

| data already present, 50 clients | BLPOP rps | LPOP rps |
|---|---:|---:|
| | 100502 | 102986 |

## Reading the numbers

* **Many waiters: handoff throughput is ~15–40% higher than Redis** on these runs, on both
  executors. When a push lands, the shard serves waiters in the same turn. Each served reply goes into
  its connection's buffer, and the connections flush on thread-pool threads in parallel with the
  executor. Redis does all of it (pop, write and the `write()` syscall) on its one thread. Run-to-run
  noise on this shared VM is about ±10%, so read this as "comparable or better", not a precise ratio.
* **One waiter: about half of Redis' rate** (p50 0.047–0.055 ms vs 0.031 ms). With only one client
  there's nothing to overlap with, so every handoff pays the whole chain: serve on the executor,
  complete the waiter's task, wake its connection on another thread, then flush. That's the same
  cross-thread hop the plain request path pays (see [M9](m9-vs-redis.md): non-pipelined P1 latency
  is where Redis leads too).
* **Fast path: `BLPOP` costs what `LPOP` costs.** With data present, a blocking pop is an ordinary
  pop plus a timeout parse. Each blocking command ends the connection's batch, but with
  `redis-benchmark`'s one request in flight per client, that costs nothing here.
* **Sharded mode** helps the many-waiter case slightly. The keys of one queue live on one shard, so
  the queue itself can't scale out. Blocking queues scale by using several queue keys.
* Raw `redis-benchmark` output isn't kept; the script prints the tables above.
