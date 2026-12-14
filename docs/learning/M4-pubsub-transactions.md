# M4 – Pub/sub and transactions

## What was built

* `SUBSCRIBE / UNSUBSCRIBE / PSUBSCRIBE / PUNSUBSCRIBE / PUBLISH / PUBSUB CHANNELS|NUMSUB|NUMPAT`. RESP2
  clients in subscribe mode get the Redis command restriction and the `["pong", ""]` quirk. RESP3 clients
  receive `>` push frames and can keep running normal commands on the same connection.
* `MULTI / EXEC / DISCARD / WATCH / UNWATCH`, plus `RESET`, `FLUSHDB` and `FLUSHALL` integration.
* Slow-subscriber protection: a subscriber is disconnected when its queued pushes exceed
  `client-output-buffer-limit pubsub` (32 MB by default).
* Transactions propagate as `MULTI … EXEC` so AOF (M5) and replicas (M8) replay them atomically. A
  read-only transaction propagates nothing.
* Tests: unit tests through the harness, raw-TCP tests (ordering, disconnect cleanup, WATCH across real
  connections, the output limit), StackExchange.Redis subscriber and `ITransaction` with conditions, and
  differential scripts against real Redis for transaction and pub/sub edge cases.

## Key concepts

### Atomicity without locks
`EXEC` runs every queued command back-to-back on the shard's single executor thread, so no other client
can interleave. This needs no lock and no undo log. It is also why Redis has **no rollback**: a runtime
error (WRONGTYPE) becomes that command's reply and the others still run. Errors found while queueing
(unknown command, wrong arity) set `Aborted`, and `EXEC` then returns `EXECABORT`. The queued arguments
are **copied** (`ToArray`) because the originals point into the pipe buffer, which is reused once the
batch is acknowledged.

### WATCH = optimistic concurrency (check-and-set)
`WatchRegistry` maps `(db, key) → clients`, mirroring Redis' `watched_keys`. Every write path already calls
`ctx.KeyModified(key)` (it bumps `dirty` for persistence). That now also calls `Database.Touch(key)`, which
invokes a `KeyTouched` delegate. The delegate is **null unless someone is watching that database**, so the
hot write path pays one null check when the feature is unused. A touch marks every watcher's
`Transaction.Dirty`. `EXEC` then replies with a null array and runs nothing. `FLUSHDB` and `FLUSHALL` touch
every watched key in the database. `EXEC`, `DISCARD`, `UNWATCH`, `RESET` and disconnect all unwatch.
`EXEC` unwatches *before* running the queue so the transaction's own writes don't poison it.

### Pub/sub fan-out: who owns which memory
* **Channel → subscribers** is a `ConcurrentDictionary<byte[], ClientSession[]>` with **copy-on-write
  arrays**. Subscribe and unsubscribe are rare: they take a lock and replace the array. Publish is hot: it
  reads one array reference with no lock and no allocation. Patterns are one volatile array of
  `(pattern, subscribers)`, also copy-on-write.
* **Serialize once.** A message is encoded once per protocol (RESP2 `*3`, RESP3 `>3`), and the same
  `byte[]` is enqueued to every subscriber.
* **Pushes do not use the reply buffer.** Each `ClientSession` has a lock-free `ConcurrentQueue<byte[]>` of
  pushes. A publisher never takes a subscriber's `OutputLock`, so a publish cannot deadlock with, or wait
  behind, the subscriber's own command batch. The connection's `FlushAsync` writes pending replies first and
  then drains the pushes, so a `SUBSCRIBE` confirmation always reaches the client before the messages.
* **Coalesced wake-ups.** `EnqueuePush` returns true only on the first push since the client's last flush.
  The hub records that client, and after each executed batch `FlushPending` wakes each such subscriber once.
  `RequestPushFlush` clears the flag *before* asking for the flush: a push that races in afterwards sets
  the flag again and is picked up by the next batch, so no wake-up is lost. Numbers are in
  `benchmarks/results/m4-pubsub.md`: pipelined PUBLISH went from 449k to 545k rps.

### Backpressure for subscribers
Pub/sub is fire-and-forget: Redis does not slow publishers down for slow subscribers. The only defence is a
per-client cap. `PendingPushBytes` counts bytes queued but not yet handed to the transport. Past the limit
the connection is aborted. This is the same policy as Redis' `client-output-buffer-limit pubsub`, though we
only enforce the hard limit, not the soft limit with a time window. The transport's output pipe adds its
own 1 MB pause threshold, so a stalled socket stops draining and the queue grows until the cap trips.

### RESP2 vs RESP3 in pub/sub
In RESP2 a subscribed connection is a one-way message stream, because a reply and a message look the same
(both are arrays). Redis therefore only allows (P)SUBSCRIBE, (P)UNSUBSCRIBE, PING, QUIT and RESET. RESP3's
push type (`>`) can be told apart from replies, so one connection can do both. StackExchange.Redis still
opens a second, subscription-only connection in RESP2 mode; the integration tests exercise that path.

### Test-harness war story: thread-pool starvation
After M4's tests were added, the full suite started failing about one run in three: SE.Redis `PING` took
more than 1 s, sockets timed out, connects to *other* test servers failed. Those servers share nothing
except the process, which pointed to the **thread pool**. Many tests use blocking sockets (`RawClient`) on
pool threads, and the servers under test run their async continuations on the same pool. On 4 cores the
pool adds threads slowly (hill climbing), so the servers stalled. The fix was a `[ModuleInitializer]` that
raises `ThreadPool.SetMinThreads` for the test assembly. The production server never blocks a pool thread.
The lesson: in-process integration tests share the runtime with the code under test, so blocking test code
can make the server look broken.

## What could break in production

* **Slow subscribers.** Without the output limit, one stuck consumer grows server memory without bound.
  With it, that consumer silently loses messages after being disconnected. Pub/sub has at-most-once
  delivery and no replay; anything that needs durability should use Streams or a queue.
* **Huge fan-out.** PUBLISH is O(subscribers + patterns), all on the executor thread. Ten thousand
  subscribers to one channel make every publish a ten-thousand-step loop that blocks every other client.
  Pattern subscriptions cost a glob match per pattern per publish.
* **WATCH on hot keys** causes livelock-like retry storms: every client keeps aborting. Use a Lua script
  (not implemented) or a different data model.
* **No rollback.** A transaction that fails halfway leaves its earlier writes applied. Callers must
  validate types before `MULTI` or design for idempotency.
* **Big transactions.** `EXEC` holds the executor for the whole queue. A transaction with 1M commands is a
  latency spike for everyone, and the queued copies use memory until `EXEC`.
* **Expired keys and WATCH.** Redis 7 treats a watched key that expired after `WATCH` as modified. Here
  only explicit writes, deletes, active-expiry deletes and flushes count; lazy expiry discovered during a
  read does not touch watchers. This is a known gap.
* **Sharding (M6).** WATCH and MULTI across keys on different shards need a cross-shard protocol. M6 runs
  transactions exclusively across all shards.

## Quiz

1. Why can Redis offer atomic transactions without locks, and why does that rule out rollback?
2. A client queues `SET a 1`, `LPUSH a x`, `GET a` in MULTI. What does EXEC return, and what is `a` afterwards?
3. What is the difference between `EXECABORT` and a null reply from EXEC?
4. Why does `EXEC` unwatch keys *before* running the queued commands?
5. Why are queued arguments copied, when normal commands use zero-copy slices of the pipe buffer?
6. Why do subscriber lists use copy-on-write arrays instead of a `ConcurrentBag` or a lock on publish?
7. Why do pub/sub messages go through a separate lock-free queue instead of the client's reply buffer?
8. In `RequestPushFlush`, what goes wrong if the pending flag is cleared *after* the flush is scheduled?
9. Why does RESP2 restrict commands in subscribe mode, and how does RESP3 remove that restriction?
10. Integration tests time out only when the whole suite runs. Name a cause that is not a server bug.

<details><summary>Answers</summary>

1. One thread runs the whole queue with nothing interleaved. Supporting undo would need an undo log for every
   type, which costs memory and CPU on every write; Redis assumes errors are programming bugs.
2. `[OK, WRONGTYPE error, "1"]`; `a` is `"1"`. Runtime errors don't stop the remaining commands.
3. EXECABORT: an error was detected while queueing (syntax, unknown command, arity), so nothing ran.
   Null: a WATCHed key changed, so the optimistic check failed and nothing ran. The client should retry.
4. Otherwise the transaction's own writes would mark it dirty. More importantly, the watch state must not
   outlive the transaction.
5. Execution of the queue happens in a later batch, after the pipe has released and reused that memory.
6. Publish is the hot path and runs far more often than subscribe. Taking a reference to an immutable
   array is wait-free and needs no allocation, while writers pay O(n) to copy, which is rare.
7. The publisher would have to take the subscriber's output lock, which the subscriber's executor batch
   might hold: contention, and with sharding (M6) a possible lock-order deadlock. It would also mix
   accounting for the output limit with ordinary replies.
8. A push arriving between "flush scheduled" and "flag cleared" sees the flag still set, so it doesn't
   schedule anything. The flag is then cleared while that message sits in the queue until some later push:
   a lost wake-up.
9. Replies and messages are both arrays in RESP2 and can't be told apart. RESP3's `>` push type is distinct.
10. Thread-pool starvation from blocking test clients sharing the process with the server (or a port or
    CPU contention issue).
</details>
