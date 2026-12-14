# M8 – Replication

Machine: 4 vCPU shared VM; primary, replica(s) and redis-benchmark all on the same box (they compete for
the same 4 cores, so absolute numbers understate both servers). Script: `benchmarks/scripts/replication.sh`.
`redis-benchmark -c 50 --threads 2 -r 1000000`, 16-byte values. "Lag" = time from the end of a 2M-SET burst
until the first replica's `slave_repl_offset` equals the primary's `master_repl_offset`.

### redis-clone (Native AOT)

| replicas | SET P1 rps | SET P16 rps | lag after P16 burst (ms) | GC pause during run, primary / replica (ms) |
|---:|---:|---:|---:|---:|
| 0 | 72516 | 570125 | - | 601 |
| 1 | 66555 | 332557 | 79 | 2007 / 1563 |
| 2 | 49925 | 379867 | 53 | 2278 / 1634 |

| full sync of 1M keys (start replica → link up) | replica RSS after | partial resync after link kill + 20k writes |
|---:|---:|---:|
| 1274 ms | 233 MB | 66 ms (sync_partial_ok=1, sync_full=3) |

### Redis 7.0.15

| replicas | SET P1 rps | SET P16 rps | lag after P16 burst (ms) | GC pause during run, primary / replica (ms) |
|---:|---:|---:|---:|---:|
| 0 | 133155 | 614062 | - | - |
| 1 | 114155 | 532198 | 53 | - |
| 2 | 88849 | 420433 | 53 | - |

| full sync of 1M keys (start replica → link up) | replica RSS after | partial resync after link kill + 20k writes |
|---:|---:|---:|
| 2709 ms | 151 MB | 61 ms (sync_partial_ok=1, sync_full=3) |


Redis ran with `--repl-diskless-sync no` (snapshot to disk, then sent). redis-clone always serialises the
captured snapshot into memory and streams it from there.

## Reading the numbers

* **Cost on the primary.** Pipelined writes drop ~35–40% with one replica (Redis: ~13–25%). Per executor
  turn, the primary encodes the turn's writes once, appends them to the backlog and queues the same
  `byte[]` to every replica. That's cheap on the executor, but every turn allocates a chunk, and the
  replica process competes for the same 4 cores. Unpipelined (P1) throughput barely moves for either
  server: round trips dominate.
* **Lag is GC, not the protocol.** During steady streaming the replica stays within a few hundred KB
  of the primary. The spikes come from stop-the-world GC pauses while the keyspace grows (each new key
  is 3–4 objects that get promoted): 1.5–2.3 s of total pause per process in a run with replicas (see
  the column). A pause on the replica shows up as lag; a pause on the primary shows up as lower
  throughput. Lag over runs: 12–1200 ms, typically ~80 ms, against a steady ~55 ms for Redis (no GC).
  Native AOT ships workstation GC, so `DOTNET_gcServer` has no effect; the fix belongs in the storage
  layout (fewer objects per key), see M9.
* **Full sync** of 1M keys is faster than Redis' disk-based sync (1.1–1.3 s vs 2.7 s): no disk round
  trip, and our snapshot format is simple. The price is memory: the whole serialised snapshot
  (~29 MB here) sits in the primary's memory until sent. Redis' diskless mode streams it instead.
* **Partial resync** after killing the replica's connection: 66 ms, the same as Redis (61 ms). It was
  ~1 s until the link retried immediately after losing an established connection.
* **Replica RSS**: 225–233 MB vs Redis' 151 MB for 1M small keys: the same per-key overhead as
  the primary (see M7), not a replication cost.
