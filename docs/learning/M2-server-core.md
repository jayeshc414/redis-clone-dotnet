# M2 – Server core: Pipelines, single-threaded execution, keyspace, expiry

## What was built

* `SocketTransport`: a Kestrel-style socket → `Pipe` adapter (receive loop, send loop).
* `RedisConnection`: read → parse batch → execute → flush → `AdvanceTo` loop per client.
* `SingleThreadExecutor`: one dedicated thread owns the keyspace; connections hand it whole batches.
* `KeyTable`: hand-written hash table with incremental rehashing and a Redis-compatible SCAN cursor.
* `Database`: lazy + active expiry; `ExpiryIndex` for O(1) random sampling of keys with a TTL.
* ~50 commands: strings (SET with every option, INCR family with int encoding, MGET/MSET…),
  keys (DEL, EXISTS, EXPIRE NX/XX/GT/LT, TTL, SCAN, RENAME…), server (HELLO, INFO, CONFIG, CLIENT, AUTH…).

## Key concepts

**Thread model.** Socket I/O and RESP parsing run on thread-pool threads, one async loop per
connection. Command execution runs on one dedicated thread. Every data structure is therefore
single-threaded: no locks, no torn reads, and MULTI/EXEC isolation comes for free. Execution uses one
core; parsing and I/O are spread across the others, which is roughly what Redis 6+ does with I/O threads.

**Batch hand-off.** A connection parses *every complete command* in its buffer (up to 1024), then
enqueues the batch once. The executor runs it and completes a per-connection `IValueTaskSource`
(`BatchCompletion`), so the hand-off costs one queue operation and zero allocations per batch. With
pipelining the cross-thread cost is amortised, which is why we match Redis at P16 but not at P1.

**`RunContinuationsAsynchronously`.** If the executor completed the connection's awaitable
synchronously, the connection's continuation (flush, parse next batch) would run *on the executor
thread* and block every other client. Forcing async continuations moves it back to the thread pool.

**Lost wake-ups.** The executor sleeps on a `ManualResetEventSlim`. The order *Reset → re-check queue
→ Wait* is what makes it correct: a producer that enqueues after our check calls `Set()` after our
`Reset()`, so `Wait` returns immediately.

**Buffer lifetime contract.** Arguments are slices of the pipe's buffer, valid until `AdvanceTo`.
The connection only calls `AdvanceTo` after the batch has executed. Anything stored is copied
(`Args.Copy`); a test (`Stored_values_do_not_alias_the_network_buffer`) scribbles over the input
buffer after SET to prove it.

**`AdvanceTo(consumed, examined)`.** On a partial frame we pass `examined = End` so `ReadAsync` waits for
new bytes. If we stopped because the batch was full, `examined = consumed`, otherwise the connection
would hang with complete commands sitting unprocessed in its buffer.

**Backpressure.** The output pipe pauses at 1 MB. A client that never reads its replies makes
`FlushAsync` block, which stops its read loop, which stops it from issuing more commands. The input
pipe threshold is set above the max bulk size (512 MB), because a parser that needs the whole frame
before consuming it would otherwise deadlock on large values.

**Why a custom hash table.** `Dictionary<K,V>` resizes in one go: growing a 10M-entry table is a
pause of hundreds of ms on the only command thread, plus a large LOH allocation. `KeyTable` keeps two
tables while rehashing and moves a few buckets per operation (plus 1 ms per server tick). SCAN uses
Redis' reverse-binary cursor, which guarantees that every key present for the whole iteration is
returned even if the table grows or shrinks between calls; a test grows the table during a scan to
check this. Chaining is intrusive (`RedisEntry.Next`), so there is no node allocation per key.

**Zero-allocation lookups.** `HashCode.AddBytes` hashes a `ReadOnlySpan<byte>`; lookups compare spans
against stored `byte[]` keys, so `GET` allocates nothing. The command table uses
`Dictionary.GetAlternateLookup<ReadOnlySpan<byte>>` (.NET 9+) after upper-casing into a `stackalloc`
buffer. `HashCode` is randomly seeded per process, which defends against hash flooding.

**Expiry: lazy + active.** Lazy: every lookup checks the deadline and deletes expired keys, so reads
are always correct. Active: keys nobody reads would leak memory, so each tick samples 20 keys from the
TTL set, deletes the expired ones, and repeats while more than 25% of the sample was expired, within
a time budget. This is probabilistic: it bounds the fraction of dead keys rather than guaranteeing
prompt deletion, and it never scans the whole keyspace.

**Int encoding.** `RedisString` stores either bytes or a `long`. INCR on an int-encoded value mutates
the long in place: no parse, no format, no allocation. `OBJECT ENCODING` reports `int`/`embstr`/`raw`.

**Deterministic time.** Handlers read `ctx.Now`, captured once per batch from an injected
`TimeProvider`. Tests use a fake clock and never sleep.

**Propagation hooks.** Handlers mark changes via `ctx.KeyModified` (dirty counter + WATCH signal) and can
override what gets propagated: `SET k v EX 10` is propagated as `SET k v PXAT <absolute>` so a replica
or AOF replay tomorrow does not restart the 10-second clock.

## Numbers

`benchmarks/results/m2-baseline.md`: ~65–75k ops/s unpipelined (Redis on the same VM: ~86k), ~1M ops/s
at pipeline depth 16 (Redis: 0.96–1.29M).

## What could break in production

* **One slow command stalls everyone.** `KEYS *` on 10M keys or `DEBUG SLEEP` blocks the executor;
  every client's latency spikes. That is inherent to the model and why Redis tells you to use SCAN.
* **Executor exceptions.** A bug that throws inside a handler fails that client's batch (the
  connection closes); it must never escape the executor loop or the whole server stops processing.
* **Clock jumps.** Expiry uses wall-clock Unix ms (it must survive restarts and replicate). An NTP step
  backwards makes keys live longer; a step forwards expires them early. Redis has the same issue.
* **Memory accounting.** `used_memory` is the GC heap, not an exact per-key accounting, so `maxmemory`
  style eviction would need its own estimates.
* **Thread-pool starvation.** Connection loops are async, but anything that blocks a pool thread (a
  synchronous hook, `.Result`) under load starves the I/O loops.

## War story: a bug that only CI found

`KeyTable` only starts a shrink from `Remove` when no rehash is in progress. If the last deletions
happen while a (grow or shrink) rehash is still running, nobody re-checks once it finishes, and the
table stays at thousands of buckets for a handful of keys. Whether that happens depends on bucket
distribution, i.e. on `HashCode`'s *random per-process seed*, so it passed locally and failed in CI.
Fix: re-check the size when a rehash completes and from the server tick (Redis does the latter in
`tryResizeHashTables`). Lesson: randomised hashing makes some bugs non-deterministic; the regression
test runs 50 rounds with different key sets to make the interleaving likely.

## Quiz

1. Why does the server hand the executor a *batch* instead of individual commands?
2. What happens if `BatchCompletion` is created without `RunContinuationsAsynchronously`?
3. Explain why `examined` must differ from `End` when the batch limit is hit.
4. Why can't `Dictionary<byte[], T>` give SCAN's guarantee? What does the reverse-binary cursor exploit?
5. Active expiry repeats while >25% of the sample is expired. What property of the keyspace does that
   estimate, and what is the worst case for memory?
6. Why is `SET k v EX 10` propagated as `SET k v PXAT …`?
7. Where are the locks in this design, and why are they (almost) never contended?

<details><summary>Answers</summary>

1. To amortise the cross-thread hand-off (queue + wake-up + completion) over every pipelined command.
2. The connection continuation runs inline on the executor thread, serialising I/O work for all clients
   behind it.
3. Otherwise `ReadAsync` waits for new bytes while complete commands are still buffered, and a client that
   sent everything and is waiting for replies hangs.
4. Dictionary's internal layout and iteration order are hidden and may change on resize. With power-of-two
   tables, bucket `i` splits into `i` and `i + size` on growth; incrementing the cursor from the high bit
   visits those after `i`, so growth never causes a skipped bucket.
5. The fraction of expired keys among keys with a TTL. Worst case: up to ~25% of TTL keys can be dead and
   still in memory, since the loop stops once samples look clean.
6. A replayed or replicated relative TTL would start counting from replay time; an absolute deadline
   means the same thing everywhere.
7. `ClientSession.OutputLock` (taken once per batch by the executor and once per flush by the connection)
   and the connection's async write gate. Contention only happens when another client pushes to this
   one (pub/sub).
</details>
