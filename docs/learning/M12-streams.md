# M12 – Streams

## What was built

* `XADD` takes auto IDs (`*`), explicit IDs, and partial IDs (`ms-*`). It also supports `NOMKSTREAM`
  and trimming with `MAXLEN`/`MINID`: exact (`=`) or approximate (`~`), with `LIMIT`.
* Reading and editing: `XLEN`, `XRANGE`, `XREVRANGE` (with exclusive `(` bounds and `COUNT`), `XDEL`,
  `XTRIM` and `XSETID`.
* `XREAD`, including `BLOCK` and `$`. It is served by the M11 blocking machinery, with FIFO order
  between waiters.
* Consumer groups:
  * `XGROUP CREATE`, `SETID`, `DESTROY`, `CREATECONSUMER` and `DELCONSUMER` (`MKSTREAM` and
    `ENTRIESREAD` included);
  * `XREADGROUP` (`>`, history IDs, `NOACK`, `BLOCK`), `XACK`;
  * `XPENDING` (summary and extended form, with `IDLE`), `XCLAIM` (all options), `XAUTOCLAIM`;
  * `XINFO STREAM [FULL]`, `GROUPS` and `CONSUMERS`, including Redis 7's `entries-read` and `lag`.
* Streams live in snapshots and AOF rewrites, as a new snapshot type 6 that carries groups, consumers
  and pending lists. The AOF and replicas get deterministic commands (see below).
* Dashboard: the key browser shows the newest 500 entries and a groups table, and it can add and
  delete entries.
* Tests:
  * two differential scripts against `redis-server`;
  * integration tests on all three executors, and unit tests of the entry log;
  * restart through SAVE, AOF and BGREWRITEAOF;
  * full sync plus live replication;
  * StackExchange.Redis, `redis-cli` and a dashboard page test.
* Benchmark: [streams vs Redis](../../benchmarks/results/m12-streams.md).

## Key concepts

### A stream is an append-only log with IDs that only grow

Every entry has an ID `ms-seq`: two unsigned 64-bit numbers, ordered first by `ms`, then by `seq`.
`*` makes `max(now_ms, last.ms)` with the next sequence number. Because of that, a clock that jumps
backwards never produces a smaller ID. The stream keeps reusing the last `ms` and bumps `seq`. An
explicit ID must be greater than the last ID, which is why `XADD s 0-0` and any ID at or below `last`
fail.

The stream also remembers three numbers that survive deletes:

* `last-generated-id`: never moves back, even when its entry is deleted;
* `max-deleted-entry-id`;
* `entries-added`: every XADD ever, including trimmed or deleted entries.

These three numbers let a consumer group's `lag` be computed without walking the log.

### The log: chunks of 100 entries

`StreamLog` stores entries in sorted chunks of at most 100. A lookup is a binary search over the
chunks' first IDs, then over one chunk. An append goes into the tail chunk or opens a new one. This is
the same shape as Redis' radix tree of listpacks, without the byte packing.

* **Approximate trimming** (`MAXLEN ~ 1000`) only removes whole chunks from the front. That is why it is
  cheap, and why a stream trimmed with `~` keeps a little more than asked. Redis does the same with its
  listpack nodes, and that is also why exact `=` trimming costs more there.
* **`XDEL`** removes one entry from its chunk. A chunk that becomes empty is dropped. Redis instead
  marks the entry deleted inside its listpack and leaves the space until the node empties.
  Here the space is freed at once, because entries are separate objects.

### Range bounds

`-` and `+` are the smallest and largest IDs. A bound without a sequence part means "the whole
millisecond": `XRANGE s 5 5` returns every `5-*` entry. The start gets `seq=0` and the end gets
`seq=max`. An exclusive bound `(5` is resolved first and then incremented or decremented. So
`XREVRANGE s + (301` *includes* `301-0`: the end `301` becomes `301-max`, and decrementing it gives
`301-(max-1)`. That was surprising enough to need a test, and it is checked against real Redis.

### Consumer groups

A group is three things: a `last_delivered_id` cursor, a **pending entries list** (PEL) and a set of
consumers.

* `XREADGROUP … >` delivers entries after the cursor and moves the cursor. Each delivered entry goes
  into the group PEL, owned by that consumer and stamped with a delivery time and a count of 1.
  `NOACK` skips the PEL.
* `XACK` removes from the PEL. That is the only "done" signal: an entry stays pending until acked,
  however many times it was read.
* `XREADGROUP … 0` (any explicit ID) reads the consumer's own PEL: the "what did I take but not finish"
  query a consumer runs after a restart. It never blocks. Entries deleted since they were delivered
  come back as `[id, nil]`.
* `XCLAIM` and `XAUTOCLAIM` move pending entries idle longer than a threshold to another consumer.
  This is how a crashed consumer's work is taken over. `XAUTOCLAIM` also reports, and removes from
  the PEL, entries that no longer exist.

Each pending entry is in two places: the group PEL, for `XPENDING` summaries and claims, and its
owner's PEL, for history reads and per-consumer counts. Every change has to update both.
`ConsumerGroup.AddPending`/`RemovePending` are the only code that touches them.

### Lag and entries-read

Redis 7 added `entries-read` (how many entries the group has consumed, counting deleted ones) and
`lag = entries-added − entries-read`. The counter can't simply be incremented forever. After
`XGROUP SETID` to an arbitrary ID, or after a delete inside the unread range, the group no longer
knows its position. Then `entries-read` becomes "invalid" (stored as −1), and it is re-estimated
where possible:

* if the cursor equals the last ID, it equals `entries-added`;
* if it is before the first entry and nothing was deleted, it is `entries-added − length`.

Redis 8 adds one more rule, which this server follows: a group whose cursor is before the
stream's first entry doesn't trust its counter either. Entries in between may have been deleted
without the counter knowing, so it is re-estimated. Redis 7.0 trusted it. This was found when CI
moved to Redis 8.0.5 and the differential test disagreed. Probes whose answer depends on the version
were moved into an integration test that pins Redis 8's values.

When it can't be known, `XINFO` reports `lag` as nil. `RangeHasTombstones` and `EstimateEntriesRead`
in `RedisStream` port this logic. The tests compare their output with real Redis.

### Blocking reads reuse M11

`XREAD BLOCK` and `XREADGROUP BLOCK` park on their keys like `BLPOP`. When an `XADD` touches the key,
the handler is re-run in serving mode. Two details are specific to streams:

* **`$` is resolved before parking.** `XREAD BLOCK 0 STREAMS s $` means "after the last ID *at the
  time I asked*". The stored arguments are rewritten with the concrete last ID. Otherwise a re-run
  would resolve `$` again and see nothing new.
* **A waiter can be woken with an error.** If its group is destroyed, or the key is deleted or
  replaced, a blocked `XREADGROUP` gets `NOGROUP` (or `WRONGTYPE`) instead of waiting forever, as
  Redis does.

### What is propagated

Stream commands depend on the clock and on state, so most are not replayed as sent:

| client ran | AOF and replicas get |
|---|---|
| `XADD s * f v` | `XADD s <generated-id> f v` |
| `XADD s MAXLEN ~ 1000 * …` that trimmed | the XADD with its ID, then `XTRIM s MAXLEN = <len>` |
| `XTRIM` (any form) | `XTRIM s MAXLEN = <resulting length>` |
| `XREADGROUP` delivering entries | one `XCLAIM … FORCE JUSTID TIME t RETRYCOUNT n LASTID id` per entry, then `XGROUP SETID … ENTRIESREAD n` |
| a read that creates a consumer | `XGROUP CREATECONSUMER` |
| `XCLAIM`/`XAUTOCLAIM` | the same `XCLAIM` form, per claimed entry |

Approximate trimming depends on chunk boundaries. A replica built from a snapshot could have
different boundaries and trim a different amount, so the primary sends the exact length it ended up
with. Read commands with side effects (`XREADGROUP`) propagate their effect, not the read. A
replica never sends replies, so replaying the read itself would be pointless. Replaying it could
also deliver a different set of entries.

### Persistence

The snapshot type stores, in order:

* the entries (ID, then field/value pairs);
* `last-id`, `max-deleted-id` and `entries-added`;
* each group: name, cursor, `entries-read`, then its consumers (name, seen time, active time);
* the PEL entries, each with its owner's name, delivery time and count.

An AOF rewrite writes the snapshot format, so it needs no extra code. A snapshot is taken from a
`Clone()` of the stream. The clone shares the immutable entries but deep-copies groups and PELs,
because those change in place.

## What could break in production

* **Unbounded PELs.** A consumer that reads with `>` and never acks grows the PEL forever. Watch
  `XPENDING` counts and run `XAUTOCLAIM` (or ack) from a supervisor.
* **Unbounded streams.** Without `MAXLEN`/`MINID` a stream only grows. Here an entry costs more
  memory than in Redis: about 47 bytes per small entry vs about 10 (see the benchmark).
* **Poison messages.** An entry that crashes every consumer gets claimed over and over. Check the
  delivery count from `XPENDING`, and move it to a dead-letter stream after N attempts.
* **Many groups on a hot stream.** Each `XREADGROUP` delivery propagates two commands. With many
  groups and replicas, replication traffic can exceed the data rate.
* **Clock trouble.** IDs never go backwards. But if a primary's clock jumps far ahead, `*` IDs are
  stuck in the future, and `MINID` trimming by time removes the wrong things.
* **Sharded mode.** A stream lives on one shard, so a single hot stream gets no benefit from more
  shards. Spread load over several streams (with different hash tags) instead.

## Quiz

1. The server clock goes back by 2 s between two `XADD s *`. What IDs come out?
2. Why can't `XADD` with `MAXLEN ~` be replicated as it was sent?
3. What does `XRANGE s 5 5` return, and what does `XRANGE s (5 +` start from?
4. A consumer reads 10 entries with `>`, crashes and restarts with the same name. How does it find
   what it hadn't finished?
5. Why is every pending entry tracked in both the group PEL and the consumer's PEL?
6. `XREAD BLOCK 0 STREAMS s $` is waiting, and another client adds two entries in one pipeline. What
   does the waiter get, and why is `$` rewritten before parking?
7. After `XGROUP SETID s g 0`, why can `XINFO GROUPS` show `lag` as nil?
8. What happens to a client blocked in `XREADGROUP` when someone runs `XGROUP DESTROY` on its group?
9. A snapshot is written from a clone of the stream. Which parts must be deep-copied, and why can
   entries be shared?
10. Pipelined `XRANGE` is faster here than in Redis, but memory per entry is about 5× higher. What
    single design choice explains both?

<details><summary>Answers</summary>

1. The second ID keeps the previous `ms` and increments `seq`, e.g. `1700000002000-0` then
   `1700000002000-1`. IDs are `max(now, last.ms)`, so they never decrease.
2. "Approximately 1000" depends on how entries fall into chunks. A replica built from a snapshot can
   have different chunk boundaries and would trim a different number. The primary sends
   `XTRIM s MAXLEN = <exact length>`.
3. `XRANGE s 5 5` returns every entry with `ms = 5` (`5-0` up to `5-max`). `(5` as a start resolves
   to `5-0` and is then incremented to `5-1`. So it starts at `5-1`, not after the whole millisecond.
4. `XREADGROUP GROUP g c STREAMS s 0` returns its own pending entries, which never block. It processes
   and acks them, then switches back to `>`.
5. The group PEL serves `XPENDING` summaries and claims across consumers, sorted by ID. The consumer
   PEL serves history reads and per-consumer counts without scanning everyone's entries. Keeping one
   and filtering would make one of the two operations scan the whole PEL.
6. It gets both entries in one reply: it is served after the pipeline's commands ran. `$` is pinned
   to the last ID at the time of the call. A re-run would otherwise read `$` as the *new* last ID and
   find nothing after it.
7. The group no longer knows how many entries it has read. Entries before the new cursor could have
   been deleted, so `entries-read` is invalid. Unless it can be estimated (cursor equal to the last
   ID, or before the first entry with no deletions), lag is unknown.
8. It is woken with `-NOGROUP` instead of waiting forever, as in Redis.
9. Groups, consumers and PELs change in place (cursor, counts, times), so they are copied. Entries
   are immutable after `XADD`, so the clone rebuilds its chunks around the same entry objects. A snapshot
   costs O(entries) pointers, not O(bytes).
10. Each entry is a separate object with ready-made field and value byte arrays. Replies copy those
    arrays without decoding anything, but every entry pays object headers and an array per field.
    Redis packs about 100 entries into one listpack with delta-encoded IDs.

</details>
