# M6 – From one thread to shared-nothing shards

## What was built

* `--execution-mode single` (default, the Redis model) and `--execution-mode sharded --shards N`
  (N ≤ 64). Both run on the same `ShardWorker`: a dedicated thread, a work queue, cron, and group commit.
* **Routing**: a key maps to `XxHash3(key or {hashtag}) % N`. Commands with argument-dependent keys
  (`ZUNIONSTORE`, `SINTERCARD`) got `KeyFinder`s. Without them, routing would have silently read
  missing keys on the wrong shard.
* **Pipelines**: a batch is cut into runs of consecutive same-shard commands. In `strict` mode (default)
  runs execute in order. In `pipeline-ordering relaxed` mode, keyed commands are scattered to all their
  shards at once and the replies are stitched back in order.
* **Cross-shard work**:
  * MGET, MSET, MSETNX, DEL, UNLINK, EXISTS and TOUCH scatter and gather under a barrier, atomically.
  * WATCH registers each key with its owning shard.
  * Keyless global commands (DBSIZE, KEYS, SCAN, RANDOMKEY, FLUSH*, EXEC, SAVE, CONFIG, INFO...) pause
    every shard.
  * Everything else that spans shards gets `CROSSSLOT`.
* **Shard-aware handlers**: SCAN cursor = `inner * N + shard`, a weighted RANDOMKEY, per-shard
  command statistics summed by INFO, and AOF writes serialised with a lock. EXEC and the AOF loader route
  each command with `ExecuteInline`.
* **Tests**: the TCP, StackExchange.Redis, pub/sub/transaction, recovery and differential suites rerun
  against 4 shards (strict and relaxed). New tests cover cross-shard scatter/gather, CROSSSLOT and hash
  tags, pipeline ordering, MSET atomicity under concurrent MGET readers, exact concurrent counters, and
  transactions/WATCH across shards. 310 tests in total.

## Key concepts

### Why Redis is single-threaded, and why that's mostly fine
With one thread owning all data there are no locks, no torn reads, and atomic MULTI/EXEC and Lua for
free, plus excellent cache locality. The cost: one core for *execution*. Network I/O, the part that
usually dominates, can still be spread across threads, as Redis 6 `io-threads` do and as this server does
in both modes (parsing and writing happen on thread-pool threads). The M6 measurement supports this: under
pipelined GETs the single executor uses **37%** of a core. It isn't the bottleneck.

### Shared-nothing sharding
Each shard is a complete single-threaded Redis over part of the keyspace. Single-key commands keep every
property above (one thread per key, no locks), and N shards give N cores of execution. Hard parts:
* **Operations spanning shards** need coordination.
* **Per-client ordering**: a pipeline must behave as if executed sequentially.
* **Global views** (DBSIZE, SCAN, KEYS, persistence) must combine all shards consistently.

### Cross-shard atomicity without deadlock: ordered barriers (VLL-lite)
A cross-shard MSET pauses the involved shards: each gets a barrier work item, parks on it, and the
coordinator runs the command once all have arrived. Two coordinators could deadlock: A holds shard 0 and
waits for 1, B holds 1 and waits for 0. The fix is to **enqueue barrier items under one global lock**, so
every shard sees barriers in the same relative order, and a coordinator can only wait behind barriers
enqueued earlier. That's the idea behind VLL ("very lightweight locking") used by Dragonfly. The lock is
held only while enqueuing (microseconds), not while executing, so disjoint cross-shard operations still
overlap.

### Per-client ordering vs throughput
Redis guarantees a client's pipeline is applied in order. Another client may see the state between two of
its commands, but never command 2's effect without command 1's.
* `strict`: runs execute one after another. Correct, but a random-key pipeline of 16 commands over 4
  shards becomes ~12 sequential cross-thread hops.
* `relaxed`: all keyed runs are dispatched at once (each shard executes its commands in order on a
  proxy session), and replies are merged in order. The client sees exactly the same replies. Commands on
  the *same* key are on the same shard, so they keep their order. What changes: *another* client may see
  this pipeline's write to shard 2 before its earlier write to shard 1. Keyless commands (SELECT, MULTI,
  …) end a relaxed run because later commands depend on their effect. Clients in MULTI or subscribe mode
  always use strict.
* Numbers: GET P16 +44% with 2 relaxed shards; strict was flat or worse.

### False sharing in statistics
The first version incremented `def.Calls` (one field per command) from every shard. With 4 shards running
GET, that cache line bounces between cores on every command, and the increments aren't atomic either.
Statistics now live in a per-shard `CommandStat[]` indexed by a dense command id and are summed only when
INFO asks. The general rule: anything written on the hot path must be owned by one core.

### Choosing a hash: XxHash3 and hash tags
Redis Cluster uses CRC16 over 16384 slots so slots can migrate between nodes. Inside one process there is
no migration, so `XxHash3 % N` is enough (and fast, with SIMD). Hash tags (`{user42}:cart`,
`{user42}:profile`) are supported with Redis Cluster semantics, so related keys can be co-located on
purpose.

## What could break in production

* **Hot keys** don't benefit from sharding: one key lives on one shard. A single hot counter caps
  throughput at one core's worth, same as Redis.
* **Cross-shard commands at scale.** Every cross-shard MGET or MSET pauses several shards; a workload
  full of them can be slower than single-threaded. Use hash tags, or keep it single-threaded.
* **Global commands** (KEYS, SCAN over everything, FLUSHALL, SAVE captures) stop every shard: a
  stop-the-world pause that grows with N.
* **Relaxed ordering** can surprise readers that assume a writer's pipeline is seen in order
  ("SET data … ; SET ready 1" across shards). Use MULTI/EXEC or hash tags for that pattern, or keep `strict`.
* **CPU oversubscription.** More shard threads than spare cores makes things worse: the 4-shard runs
  on 4 vCPUs fell back because shards, I/O threads and the benchmark competed. Size shards to
  cores minus I/O needs.
* **Lua / modules / blocking commands** (not implemented) are much harder under sharding, which is why
  Dragonfly needed a full transactional framework.

## Quiz

1. Why does adding shards not improve P=1 throughput here, and what *is* the bottleneck at P=1?
2. The single-thread executor runs at 37% CPU under pipelined GETs but at 91% under LPOS. What does
   that predict about sharding for each workload, and did the numbers agree?
3. Explain how two cross-shard MSETs could deadlock, and how ordered barrier enqueueing prevents it.
4. What exactly does `pipeline-ordering relaxed` give up? Give a two-command example where another
   client can tell the difference.
5. Why do keyless commands such as SELECT end a relaxed run?
6. Why did `def.Calls++` become a per-shard array, and what's the general principle?
7. Why must `ZUNIONSTORE` have a custom key finder in sharded mode, and what goes wrong without one?
8. How does SCAN keep its guarantee ("a key present for the whole scan is returned") across shards?
9. When would you pick hash tags, and what do they cost?
10. Your service does `MGET` of 50 unrelated keys per request. Which mode do you pick and why?

<details><summary>Answers</summary>

1. Each client waits for its reply before sending again, so per-request latency (syscalls, wake-ups,
   two thread hops) bounds throughput, not execution work. More shards don't shorten that path.
2. GETs: execution isn't on the critical path, so little gain; strict even loses from extra hops. LPOS:
   execution is the bottleneck, so sharding should scale. It did: +25% strict, +82% relaxed with 3
   shards, and a fall-back at 4 shards from CPU oversubscription.
3. Shard 0 parks at A's barrier while B's barrier sits behind it in shard 0's queue; shard 1 parks at
   B's barrier while A's sits behind it. Each waits for the other. If barriers are enqueued under a lock,
   both shards hold A's barrier ahead of B's (or the reverse), so one coordinator finishes first.
4. Cross-shard order as seen by *other* clients. Client X pipelines `SET a 1`, `SET b 1` (different
   shards). In relaxed mode, client Y can read `b=1` and then `a` missing. That's impossible in Redis.
5. Later commands depend on their effect (SELECT changes the database for the following keys, MULTI
   makes them queue), so they act as ordering points.
6. Every shard writing the same cache line causes cache-line ping-pong (and lost updates). Data written on
   the hot path should be owned by a single core and aggregated lazily.
7. Its keys are given by `numkeys`, not by a fixed position, so the static key spec only saw the
   destination. The command would run on the destination's shard and treat the other inputs as missing,
   giving silently wrong results instead of CROSSSLOT.
8. The cursor encodes (shard, inner cursor). Each shard's table is scanned with its own reverse-binary
   cursor (which keeps the guarantee across resizes), one shard after another.
9. When keys are used together (multi-key commands, transactions): they then live on one shard and
   avoid barriers. The cost is load balance: a huge tag (all keys with `{user}`) becomes one hot shard.
10. Single-threaded, or hash-tag the 50 keys if they belong together. An untagged 50-key MGET touches
    every shard and pauses all of them on every request.
</details>
