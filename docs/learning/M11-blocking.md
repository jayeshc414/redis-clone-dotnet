# M11 – Blocking commands

## What was built

* `BLPOP`, `BRPOP`, `BLMOVE`, `BRPOPLPUSH`, `BLMPOP`, `BZPOPMIN`, `BZPOPMAX`, `BZMPOP`, plus their
  non-blocking multi-key forms `LMPOP` and `ZMPOP`.
* Timeouts in fractional seconds, with 0 meaning forever. Error messages are Redis 7's.
* FIFO fairness: clients waiting on the same key are served in arrival order.
* Inside `MULTI`, a blocking command never waits: it replies nil if nothing is there.
* A client that disconnects, or is killed with `CLIENT KILL`, while waiting is forgotten. Nothing is
  popped for it.
* It works on the single-threaded executor and the sharded one. Keys must be on one shard, or the
  command gets `CROSSSLOT`, as in Redis Cluster.
* Served pops reach the AOF and replicas as the plain command that actually ran. For example, a
  served `BLPOP` is written as `LPOP key`.
* `blocked_clients` in `INFO clients`, and `flags=b` in `CLIENT LIST`.
* Tests:
  * integration tests on all three executors;
  * a differential script against `redis-server`;
  * `redis-cli` and StackExchange.Redis tests;
  * AOF restart and replication tests for served pops.
* Benchmark: [producer/consumer handoff vs Redis](../../benchmarks/results/m11-blocking.md).

## Key concepts

### Blocking without blocking the executor

The executor thread can never wait. Here, as in Redis, a blocking command that finds nothing to pop
does three things:

1. It records a `BlockedClient`: the command's arguments, its keys, its database and a deadline.
2. It appends that client to a FIFO queue for each key it waits on. The queues live in
   `BlockingRegistry`, one per shard.
3. It returns without writing a reply.

The connection sees `PendingBlock` once the batch has run. It stops parsing further commands from
that client and awaits one of three things:

* the wait's completion;
* the timeout;
* the socket's next read (only to notice a disconnect; data that arrives is kept for later).

So a parked client costs a small object and an awaiting task: no thread, and no busy polling.

### Ready keys: serving after the write, not inside it

A push must not serve waiters from inside `RPUSH`'s handler. That would interleave two commands,
and the `RPUSH` reply would count elements that were already gone. Instead, every key modification
already goes through `Database.Touch`, the hook WATCH uses. If someone is waiting on that key, the
key goes into a *ready* list.

After each command (`Shard.Call`), the shard serves the ready keys. For each queue, in order, it
re-runs the waiter's original command handler in "serving" mode. If the handler pops something, its
reply goes into the waiter's output buffer. If it still finds nothing, it sets `WouldBlock` and the
waiter keeps its place in line. That covers two cases: a key that was pushed and popped again in
the same transaction, and a key that now holds a different type.

Re-running the real handler means all eight commands share one code path for "pop if possible".
They differ only in what they do when they can't pop.

### Chains

A served `BLMOVE a b` pushes onto `b`, which can make `b` ready for another waiter. The serving loop
runs until no key is ready, so one `RPUSH a` can wake a whole chain in one turn. Redis does the same
in `handleClientsBlockedOnKeys`.

### Transactions

Two rules:

* A queued `BLPOP` inside `MULTI` can't wait: the transaction must run atomically. It replies nil at
  once.
* A push inside a transaction doesn't serve waiters until `EXEC` finishes. So waiters never see an
  intermediate state: `RPUSH q a; LPOP q; RPUSH q b` serves `b`.

`EXEC` sets `InExec`, which suppresses serving per command. It serves every shard once the
transaction is done.

### Races: the state machine

The executor (serving) and the connection (timeout or disconnect) can act on one waiter at the same
moment. `BlockedClient` has one atomic state:

```
Waiting ──TryBeginServe──▶ Serving ──▶ Done        (reply written by the shard)
   │                         │
   │                         └─CancelServe─▶ Waiting (still nothing to pop)
   └──TryAbandon──▶ Abandoned                      (timeout, disconnect, CLIENT KILL)
```

Both transitions out of `Waiting` are compare-and-swap operations, so exactly one side wins:

* If a timeout loses the race, a shard is writing the reply right now. The connection awaits
  `Completion` and doesn't write a nil reply as well.
* If serving loses, the waiter is skipped and unlinked from the queue. Its turn passes to the next
  waiter in line.

### When the reply is released

A served reply goes into the client's output buffer at once, under its output lock. But the
completion that wakes the connection is only signalled at the end of the shard's turn, after the
turn's propagation has been flushed to the AOF buffer (`UnblockQueue.Drain` in `EndTurn`). The
client sees its element no earlier than any other write of that turn would be acknowledged.

### Disconnect detection

Redis notices a closed socket in its event loop and unblocks the client. Here the waiting connection
keeps a read pending on the socket:

* If the read completes empty or with an error, the client is gone: abandon the wait.
* If it completes with data, the client pipelined more commands behind the blocking one. Keep the
  read for the main loop, so those commands run after the blocked one is answered, in order.

`CLIENT KILL` abandons the wait synchronously, so a push right after the kill can't be popped for a
connection that is about to close.

### What is propagated

A replica or AOF replaying `BLPOP q 0` would itself block, or pop at a different time. So the
command that ran is what gets propagated:

| served command | propagated as |
|---|---|
| `BLPOP` / `BRPOP` | `LPOP key` / `RPOP key` |
| `BLMOVE` / `BRPOPLPUSH` | `LMOVE src dst <from> <to>` |
| `BLMPOP` / `LMPOP` | `LPOP` / `RPOP key count` |
| `BZPOPMIN` / `BZPOPMAX` | `ZPOPMIN` / `ZPOPMAX key` |
| `BZMPOP` / `ZMPOP` | `ZPOPMIN` / `ZPOPMAX key count` |

A wait that times out changes nothing and propagates nothing. A replica refuses blocking pops with
`READONLY`, as it refuses any other write. The replication stream (the primary link) never blocks:
a blocking command arriving there would reply nil.

### Sharded mode

Waiters are per shard. A key's waiters live on the shard that owns the key, so serving is a local
decision on that shard's thread, with no cross-shard locking. Multi-key blocking commands must hash
to one shard (use a `{tag}`), or they get `CROSSSLOT`, as in Redis Cluster. That restriction is what
keeps serving local.

## What could break in production

* **Fairness is per key, not global.** A client waiting on `a b` is in two queues. A busy `a` can
  keep serving clients ahead of it while `b` stays empty. Redis behaves the same way.
* **Long-lived waiters hold connections.** 10,000 workers in `BLPOP q 0` are 10,000 sockets and
  10,000 pending reads. Watch `blocked_clients` and `maxclients`.
* **Timeouts are approximate.** They run on the connection's timer. Under load, a reply can arrive
  a few milliseconds late. A wait that has already been served is never also answered with nil.
* **Lost work on the consumer side.** `BLPOP` deletes the element before the client has processed
  it. If the consumer crashes, the element is gone. `BLMOVE` into a processing list (the reliable
  queue pattern) or a stream consumer group (M12) solves this.
* **Large `COUNT` values** in `BLMPOP` and `BZMPOP` pop many elements in one executor turn. That's
  bounded by the collection size, but still a latency spike for everyone on that shard.
* **Cross-shard waits are impossible by design.** An application that waits on keys spread across
  the keyspace must use hash tags, or wait in several connections.

## Quiz

1. Why can't a push serve waiters directly from inside its own handler?
2. A client runs `BLPOP q 0`, and another runs `MULTI; RPUSH q a; LPOP q; EXEC`. What does the
   waiter get, and why?
3. What does a replica receive when a primary's `BLMOVE` waiter is served, and why not the
   `BLMOVE` itself?
4. A waiter's timeout fires at the same instant a shard starts serving it. What prevents a double
   reply?
5. How does the server notice that a blocked client went away, given that it isn't reading
   commands from it?
6. `BLPOP q 0` is waiting, and someone runs `SET q hello`. What happens to the waiter? And after
   `DEL q; RPUSH q x`?
7. Why does `BLPOP` inside `MULTI` reply nil instead of waiting?
8. In sharded mode, why must `BLMOVE src dst` keys hash to the same shard?
9. How would you build a queue where an item is not lost if the consumer crashes after taking it?
10. The handoff benchmark shows higher throughput than Redis with 50 waiters, but lower with one.
    Where does the extra single-waiter latency come from?

<details><summary>Answers</summary>

1. The handler is in the middle of a command. Serving would interleave another client's pop with
   it: the push's reply (the new length) would be wrong, and the waiter could see half-applied state
   in a transaction. Ready keys defer serving until the command, or the whole `EXEC`, finishes.
2. Nothing. The waiter keeps waiting. Serving happens after `EXEC`, when `q` is empty again. The
   re-run handler finds nothing, sets `WouldBlock`, and the waiter keeps its place in line.
3. `LMOVE src dst <from> <to>`: the deterministic operation that actually ran. Replaying `BLMOVE` on
   the replica would block, or pop at another time.
4. The atomic state. Serving moves `Waiting → Serving` with a compare-and-swap, and the timeout tries
   `Waiting → Abandoned`. Only one succeeds. A losing timeout awaits completion instead of writing
   nil.
5. The connection keeps a read pending on the socket while it waits. A read that completes with no
   data, or fails, means a disconnect, and the wait is abandoned. A read with data means pipelined
   commands, which are kept for later.
6. It keeps waiting: a key of the wrong type doesn't wake it with an error, which matches Redis.
   After `DEL` and `RPUSH`, it's served `x`. (If `q` already held a string when `BLPOP` arrived, the
   reply would be `WRONGTYPE` at once.)
7. A transaction runs atomically on the executor and can't be suspended halfway. Waiting would
   block every other client.
8. Both keys are read and written in one serving step on one shard's thread. Across shards, that
   would need a cross-shard barrier on every serve. Like Redis Cluster, the server rejects the
   command (`CROSSSLOT`) instead.
9. `BLMOVE queue processing RIGHT LEFT 0`. Then `LREM processing 1 item` once the item is done. A
   reaper moves items that sit in `processing` too long back to the queue. Or use a stream consumer
   group, with pending entries and `XCLAIM`/`XAUTOCLAIM`.
10. Each serve completes a task that wakes the waiting connection on a thread-pool thread. That
    thread then flushes the reply. Redis writes the reply in its event loop on the same thread.
    With many waiters, the hop overlaps with other work and the sharded executor uses several
    cores. With one waiter, every handoff pays the full hop.

</details>
