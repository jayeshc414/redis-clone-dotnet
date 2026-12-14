# Architecture

redis-clone is one .NET 10 process: a socket front end on the thread pool, one or more executor threads
that own the data, and persistence and replication hooked in at the end of every executor turn.
This page shows how a command flows through it and why each piece looks the way it does. The
per-milestone notes in [`docs/learning`](learning) go deeper and end with a quiz.

```mermaid
flowchart LR
    subgraph IO["thread pool: one RedisConnection per client"]
        S[Socket] --> RX[receive loop → input Pipe]
        RX --> P["CommandParser<br/>(zero-copy slices)"]
        P --> B[RequestBatch]
        OUT[output Pipe → send loop] --> S
    end
    subgraph EX["executor thread(s): own the data, no locks"]
        Q[ShardWorker queue] --> SH["Shard.Execute<br/>(validate, dispatch)"]
        SH --> H[command handler]
        H --> DB[(Database: KeyTable + ExpiryIndex)]
        H --> W[RespWriter → client buffer]
        SH --> PR[Propagate]
        SH -->|end of turn| ET["EndTurn: AOF write/fsync,<br/>replication chunk, pub/sub wake-ups"]
    end
    B -->|ExecuteAsync| Q
    ET -->|BatchCompletion| OUT
    PR --> AOF[AofWriter]
    PR --> RM["ReplicationManager<br/>(backlog + replicas)"]
    RM -->|push queue| OUT
```

## Request path

1. **Transport** (`Network/SocketTransport`). Like Kestrel's socket transport: a receive loop reads from
   the socket straight into an input `Pipe` (pooled 16 KB segments); a send loop drains an output `Pipe`.
   No per-operation allocation. Output backpressure: when 1 MB is queued, `FlushAsync` waits, which
   pauses that client's read loop.
2. **Parsing** (`Protocol/CommandParser`, `RequestBatch`). Each read is parsed into as many complete
   commands as it holds (pipelining), up to 1024 per batch. Arguments are `ReadOnlyMemory<byte>` slices
   *into the pipe's buffers*. Nothing is copied unless an argument straddles two segments (then into a
   per-connection `ByteArena`). The buffer is released (`AdvanceTo`) only after the batch has executed.
   Parsing allocates 0 bytes per command (BenchmarkDotNet, M1).
3. **Hand-off** (`ICommandExecutor.ExecuteAsync`). The batch goes on the owning executor's queue. The
   connection awaits a reusable `IValueTaskSource` (`BatchCompletion`), so the await allocates nothing.
4. **Execution** (`Server/Shard`). The executor thread looks the command up in `CommandTable`, checks
   arity, auth, MULTI queuing, subscribe mode, MISCONF and READONLY, then calls the handler with a
   reused `CommandContext`. Handlers write replies through `RespWriter` into the client's pooled output
   buffer. RESP3 types are downgraded on the fly for RESP2 clients.
5. **End of turn** (`Shard.EndTurn`, Redis' `beforeSleep`). After a *group* of batches (up to 256
   clients): the AOF gets one write (and one fsync under `appendfsync always`: group commit), the
   replication stream gets one chunk, pub/sub subscribers get woken. Only then are the batches completed,
   so a client never sees an acknowledgement for a write the AOF hasn't received.
6. **Reply**. The connection copies replies, then queued pushes (pub/sub, replication stream), into the
   output pipe and flushes.

## Concurrency model

| mode | how | when it wins |
|---|---|---|
| **single** (default) | One executor thread owns every key, like Redis. Network I/O and parsing run on thread-pool threads in parallel with it. | Everything multi-key (MULTI, WATCH, Lua-like atomicity) is trivially atomic; no coordination cost. |
| **sharded** | N executor threads, keys partitioned by `XxHash3(key or {hashtag}) % N`. Cross-shard commands pause exactly the shards involved at ordered barriers (VLL-style, no deadlock). Split commands (MGET, MSET, DEL, EXISTS, …) scatter and gather. Others get `CROSSSLOT`. `pipeline-ordering relaxed` runs a pipeline's independent commands on several shards at once. | CPU-heavy commands (LPOS, big sorted-set ranges): +80% on 3 shards. Simple GET/SET at 4 cores: the single thread was never the bottleneck (37% busy), the network path is. |

Numbers and analysis: [m6-sharding](../benchmarks/results/m6-sharding.md). Executor threads use no locks
around data. Everything shared between threads is in `ServerState` and is explicitly thread-safe (pub/sub
hub, client registry, propagator buffers, replication state).

## Storage

* **`KeyTable`**: the keyspace. Separate chaining over power-of-two arrays with **incremental rehash**
  (Redis' `dict.c`): a resize moves a few buckets per operation instead of pausing, SCAN uses a
  reverse-binary cursor that survives resizes, and random sampling is O(1). Lookups take the key as
  `ReadOnlySpan<byte>` straight from the network buffer, so no key is allocated for a read.
* **`ExpiryIndex`**: a dense array of keys with a TTL, for O(1) random sampling by the active expiry
  cycle (sample 20, repeat while >25% expired, time-boxed). Lazy expiry happens on every lookup.
* **Values**: `RedisString` (int-encoded when canonical, like Redis' `int` encoding), `RedisList` (own
  growable ring-buffer deque), `RedisHash`/`RedisSet` (`Dictionary`/`HashSet` with span-keyed alternate
  lookups), `RedisSortedSet` (**own skip list** with span widths for O(log n) rank, plus a dictionary
  member → score).
* **Cost**: ~260–300 bytes per small string key, against ~94 for Redis (measured in M9), because every
  key is 3–4 heap objects (entry, key array, value object, value array) where Redis packs SDS strings
  and uses embedded encodings. Those objects are also what the GC has to trace and promote (see trade-offs).

## Persistence ([M5 note](learning/M5-persistence.md))

* **Snapshot** (`.rcdb`, own format with CRC64): SAVE/BGSAVE take a **capture** (a short pause that
  copies entry references and deep-copies mutable collections; ~120–160 ms per 1M keys), then
  serialise on a background thread. That's .NET's stand-in for `fork()` + copy-on-write. Files are
  written to a temp name, fsynced, renamed, and the directory fsynced.
* **AOF**: Redis-7-style multi-part (manifest + BASE snapshot + INCR command logs). `always` (fsync per
  turn, group commit), `everysec` (background fsync thread), `no`. Rewrite = switch to a new INCR file,
  capture, write BASE in the background, publish a new manifest atomically. No rewrite buffer is needed.
  Loading tolerates a truncated tail and a dangling `MULTI`.
* **Determinism**: what's propagated must replay to the same state: relative TTLs → absolute,
  `SPOP` → `SREM` of the popped members, `INCRBYFLOAT` → `SET` of the result, `EXEC` → `MULTI … EXEC`,
  expired keys → explicit `DEL`.

## Replication ([M8 note](learning/M8-replication.md))

The same propagation hook feeds a `ReplicationManager`: a 1 MB ring **backlog** addressed by absolute
offset, and one lock-free push queue per replica (the pub/sub machinery). PSYNC2 protocol: full sync
from a capture taken with all shards paused (snapshot at offset X + buffered stream after X), partial
resync from the backlog, `replid2` so siblings follow a promoted replica without a full sync, `WAIT`
awaited on the connection (never on the executor). Replicas apply the stream through the normal
executor as a privileged client and never expire keys themselves.

## Pub/sub and transactions ([M4 note](learning/M4-pubsub-transactions.md))

* Channel → subscribers is a copy-on-write array per channel (publish is a lock-free read). Each
  message is serialised once per protocol and enqueued to subscribers' lock-free queues; flushes are
  coalesced per turn. A slow subscriber is disconnected at 32 MB queued.
* MULTI queues copies of the arguments. EXEC runs them back-to-back on the executor (Global in sharded
  mode: all shards paused), so it's atomic. There's no rollback, as in Redis. WATCH is driven by a
  `KeyTouched` callback that costs nothing unless some key is watched.

## Build and deployment ([M7 note](learning/M7-native-aot-docker.md))

Every library project is `IsAotCompatible` with warnings as errors, so trimming and AOT problems fail
the normal build. `PublishAot` produces a 3.6 MB executable that starts in 12–19 ms (JIT: ~115 ms) with
10 MB idle RSS. The Docker image is 26 MB: Ubuntu chiseled `runtime-deps`, non-root, no shell.

## Main trade-offs, measured

| decision | benefit | cost | numbers |
|---|---|---|---|
| Managed heap, objects per key | Safety, productivity, normal .NET collections | 2× Redis' memory per key, and GC pauses while the keyspace grows | [M9 memory](../benchmarks/results/m9-vs-redis.md), [M8 lag](../benchmarks/results/m8-replication.md) |
| Single executor + thread-pool I/O | Redis semantics for free; parsing and I/O in parallel with execution | One core of execution | [M6](../benchmarks/results/m6-sharding.md) |
| Capture instead of fork | Works without fork, no COW memory doubling | A pause proportional to the key count | [M5](../benchmarks/results/m5-persistence.md) |
| Group commit for `appendfsync always` | 3–5× throughput under fsync-per-write durability | Replies held until the group's fsync | [M5](../benchmarks/results/m5-persistence.md) |
| Native AOT | 8× faster start, 4× less idle memory | Workstation GC only, no dynamic PGO, no runtime codegen | [M7](../benchmarks/results/m7-aot.md) |

## Source map

| folder | contents |
|---|---|
| `src/RedisClone.Core/Protocol` | RESP reader/writer, command parser, request batch |
| `src/RedisClone.Core/Network` | socket transport, per-connection loop, accept loop and lifecycle |
| `src/RedisClone.Core/Server` | executors (single, sharded, shard worker), shard, client session, config, pub/sub hub, WATCH registry |
| `src/RedisClone.Core/Commands` | command table and handlers by family |
| `src/RedisClone.Core/Storage` | keyspace hash table, expiry index, value types, glob matcher |
| `src/RedisClone.Core/DataStructures` | skip list, deque |
| `src/RedisClone.Core/Persistence` | snapshot format and capture, AOF writer/loader/manifest, persistence manager |
| `src/RedisClone.Core/Replication` | replication manager (primary side), replica link, backlog |
| `src/RedisClone.Server` | `Program.cs`: argument parsing, signals |
| `tests/RedisClone.Tests` | unit tests, in-process TCP tests, differential tests against a real `redis-server`, StackExchange.Redis and `redis-cli` compatibility, recovery, replication |
| `bench/RedisClone.Benchmarks` | BenchmarkDotNet: parser and data structures |
| `benchmarks/` | redis-benchmark scripts and saved results |
