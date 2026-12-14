# M4 – Pub/sub throughput

Machine: 4 vCPU cloud VM (shared), Ubuntu 24.04, .NET 10 Release (JIT). Real Redis 7.0.15 on the same VM, `--save "" --appendonly no`.
Two `redis-cli subscribe bench` subscribers are connected. Load: `redis-benchmark -q -c 50 -n 200000 -P <P> publish bench hello`.

| Server | P=1 rps | P=16 rps |
|---|---:|---:|
| redis-clone, one thread-pool flush per message per subscriber (first cut) | 49,419 | 449,438 |
| redis-clone, flushes coalesced per batch (`PubSubHub.FlushPending`) | 54,885 | 544,959 |
| Redis 7.0.15 | 173,762 | 507,614 |

For reference, `SET` at P=1 on redis-clone ran at 71k rps in the same session.

Reading the numbers:

* **Coalescing matters when pipelined.** With P=16 one batch carries up to 16 publishes. The first version
  queued a thread-pool work item for every message to every subscriber. Collecting the subscribers that have
  pending pushes and waking each one once per batch (Redis' `clients_pending_write` handled in `beforeSleep`)
  gave +21%, which puts us slightly ahead of single-threaded Redis. Part of the reason is that subscriber
  socket writes happen on other cores.
* **At P=1 we are about 3x behind Redis.** That gap is not pub/sub. Every request crosses threads twice
  (connection → executor → connection), and that hop limits all unpipelined commands. The executor work
  for PUBLISH itself is small. M6 measures the cross-thread cost, and M9 compares it in Docker on equal
  terms. This VM is noisy: Redis' own P=1 numbers ranged from 86k (SET, M2) to 174k (PUBLISH) between runs.
