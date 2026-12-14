# M8 – Primary/replica replication

## What was built

Asynchronous primary → replica replication speaking Redis' PSYNC2 protocol:

| piece | where |
|---|---|
| Replication stream: every executed write, as RESP, with `SELECT` when the db changes | `Replication/ReplicationManager.cs` (an `ICommandPropagator`, next to the AOF) |
| Backlog: a ring of the last `repl-backlog-size` (1 MB) stream bytes, addressed by absolute offset | `Replication/ReplicationBacklog.cs` |
| Primary side: `PSYNC`/`SYNC`, `REPLCONF listening-port/capa/ack`, full and partial sync, `WAIT` | `ReplicationManager`, `Commands/ReplicationCommands.cs` |
| Replica side: connect, handshake, load snapshot or continue, apply stream, ACK every second, answer `GETACK` | `Replication/ReplicaLink.cs` |
| `REPLICAOF host port` / `REPLICAOF NO ONE` (promotion), `ROLE`, `INFO replication`, read-only replicas | `ReplicationCommands`, `Shard.Execute` |
| Replicas never expire keys themselves | `Database.Expiry` (`ExpiryPolicy`) |

Works with real tools: `redis-cli --replica` connects as a replica, syncs and prints the stream (an
integration test checks it). The snapshot payload is our own format, so a real `redis-server` can't
replicate from us, or we from it; the wire protocol around it is Redis'.

## Key concepts

### Offsets and replication IDs
The stream is one infinite byte sequence. `master_repl_offset` is how many bytes of it exist. A replica's
`slave_repl_offset` is how many it has *applied*. Every byte has an absolute position, so "what do you
have?" is answered by a single number. The **replication ID** names the history the offsets belong to:
offset 1000 of history A is unrelated to offset 1000 of history B.

### The handshake
```
replica → PING                        ← +PONG
replica → REPLCONF listening-port N   ← +OK
replica → REPLCONF capa psync2        ← +OK
replica → PSYNC <replid> <offset+1>   ← +CONTINUE <replid>                  (partial)
                                      ← +FULLRESYNC <replid> <offset>       (full)
                                        $<len>\r\n<snapshot bytes>          (no trailing CRLF)
                                      ← stream...
replica → REPLCONF ACK <offset>         every second, and in reply to REPLCONF GETACK *
```

### Full sync: one consistent cut
`PSYNC` is a *Global* command: with the sharded executor every shard is paused, and in single-threaded
mode it's the only thing running. In that instant we (1) flush pending stream bytes, (2) note
`master_repl_offset`, (3) register the replica as "waiting" so that all *later* stream bytes are buffered
for it, and (4) capture the dataset (the same capture BGSAVE uses, M5). Snapshot = state at offset X;
buffered stream = everything after X. The background task serialises the capture and queues
`snapshot + buffered stream` to the connection in that order. Nothing is lost or applied twice. This is
exactly why Redis' `fork()` point matters, and why we capture instead of forking (no `fork()` in .NET).

### Partial resync and the backlog
A replica that reconnects sends `PSYNC <replid> <its offset + 1>`. If the ID matches and those bytes are
still in the ring buffer, the primary answers `+CONTINUE` and sends only the missing tail: 66 ms instead
of a full snapshot. Backlog sizing is a trade-off: `size ≥ write rate (bytes/s) × longest outage you
want to survive`. A 1 MB backlog at 10 MB/s of writes covers a 100 ms blip.

### PSYNC2: surviving failover without a full resync
On `REPLICAOF NO ONE` the promoted replica keeps its data and offset, moves the old ID to `master_replid2`
with `second_repl_offset = offset + 1`, and starts a new ID. A sibling replica that still follows the old
primary's history can switch with `PSYNC <old id> <offset+1>`: the new primary accepts it because the
offset is within the shared part of the history. Tested: promote replica 1, point replica 2 at it →
`sync_partial_ok:1`, `sync_full:0`.

### Why replicas never expire keys on their own
If the replica deleted expired keys itself, its dataset would depend on its own clock and on *when* it
applied each command. A key could vanish on the replica a few ms before the primary's `INCR` on it arrives,
and the replica would then compute `INCR` from 0. Instead:
* The primary turns every expiry (lazy or active) into an explicit `DEL` in the stream (since M5, for the AOF).
* On a replica the active expiry cycle doesn't run. For normal clients, reads treat a logically
  expired key as missing (`ExpiryPolicy.Passive`) without deleting it, so readers don't see stale data.
* The primary's link sees every key that physically exists (`ExpiryPolicy.Ignore`), so stream
  commands compute exactly what the primary computed.

The `Replica_never_expires_keys_on_its_own` test advances the replica's clock by 1000 days. `GET` returns
nil, `DBSIZE` still counts the key, an `APPEND` from the primary still finds it, and only the primary's
`DEL` removes it.

### Determinism of what is propagated
Replication only works if replaying the stream recreates the primary's state. The rules from M5 pay off
again: relative TTLs go out as absolute (`SET … PXAT`, `PEXPIREAT`), random commands as their effect
(`SPOP` → `SREM` of what was popped), `INCRBYFLOAT` as `SET` of the result, and `EXEC` as
`MULTI … EXEC` so the replica applies a transaction atomically too.

### Where the stream hooks in, and why the executor never waits
AOF and replication receive the same calls (`Propagate` per command, `FlushBatch` per executor turn),
composed by `ServerState` into one `CompositePropagator` only when both exist. Zero replicas costs zero:
the feed is installed when the first replica attaches. At the end of a turn the primary allocates the
turn's bytes once, appends them to the backlog and enqueues the *same* array on every replica's lock-free
push queue (the M4 pub/sub machinery). The socket write happens on the thread pool. A slow replica grows
its queue until `client-output-buffer-limit replica` (256 MB) cuts it off. It then reconnects and resyncs,
partially if the backlog still covers the gap. The executor never blocks on a replica.

### WAIT without blocking the executor
`WAIT n timeout` must not block: blocking the executor thread would stop every client. The handler
(on the executor) records the stream offset the client's writes reach and returns without replying. The
connection then awaits the replicas' ACKs asynchronously and writes the integer reply. To keep replies
in order, the parser ends the batch at `WAIT`: commands pipelined behind it run only afterwards. The
primary also sends `REPLCONF GETACK *` so replicas answer immediately instead of at their 1 s tick.

### Applying the stream on the replica
The link parses the stream with the normal parser into batches (up to 16K commands, larger than a
client's 1K because one connection carries all writes) and runs them through the normal executor, as a
client with `IsPrimaryLink` set: allowed to write despite `READONLY`, exempt from `MISCONF`, replies
discarded. Bytes count toward the replica's offset only after they've executed, so an ACK never claims
more than is applied. `GETACK` is intercepted by the link so its ACK reports the offset just before it.

## What could break in production

* **Asynchronous means lossy failover.** The primary acknowledges a write before any replica has it. If
  it dies, promoting a replica loses whatever was in flight. `WAIT` narrows the window for one client but
  is not consensus: a `WAIT` timeout still leaves the write on the primary.
* **Split brain.** There is no failure detector (no Sentinel). Two nodes promoted at once both accept
  writes. Redis' `min-replicas-to-write` (refuse writes with too few healthy replicas) is not implemented.
* **Backlog too small** → every reconnect becomes a full sync → snapshot captures and transfers that
  slow the primary → more disconnects (the resync storm).
* **Full sync memory.** The serialised snapshot is held in memory per syncing replica. Many replicas
  syncing a big dataset at once multiply that. Redis shares one RDB between replicas that attach
  during the same BGSAVE.
* **GC pauses become replication lag.** Measured: 1.5–2.3 s of total pause during a growing-keyspace
  benchmark; the replica falls behind during each pause.
* **Restart = full sync.** The replica doesn't persist its replication ID/offset (Redis 7 stores them in
  the RDB aux fields), so a restarted replica always does a full sync.
* **Chained replication isn't supported** (`PSYNC` to a replica is refused). Supporting it would need the
  link to apply a batch and feed it to sub-replicas atomically with respect to snapshot captures.
* **No auth on the replication link** beyond `masterauth`/`requirepass`, and no TLS. Anyone who can
  reach the port and send `PSYNC` gets a full copy of the data.
* **Writable replicas diverge.** With `replica-read-only no`, local writes aren't propagated and are
  overwritten by the next full sync.

## Quiz

1. What exactly does a replica send in `PSYNC`, and what three answers can the primary give?
2. Why must the dataset capture, the reported offset and the start of stream buffering happen at one
   instant? What goes wrong if the capture happens a little later?
3. How would you size `repl-backlog-size`?
4. After a failover, how can a sibling replica avoid a full resync with the newly promoted primary?
5. Why don't replicas expire keys themselves? What would `INCR` on a just-expired key do otherwise?
6. Why are relative TTLs propagated as absolute timestamps?
7. How does `WAIT` work here without blocking the single executor thread, and how is reply order kept?
8. Why does the replica count bytes toward its offset only after executing them?
9. A replica keeps falling behind and getting disconnected. What are the possible causes, and which
   numbers would you look at?
10. Replication is asynchronous. What guarantee does `WAIT 1 0` give a client, and what doesn't it give?

<details><summary>Answers</summary>

1. `PSYNC <replication id> <offset+1>` (or `? -1` when it has nothing). Answers: `+CONTINUE [id]`
   (send the backlog tail), `+FULLRESYNC <id> <offset>` followed by the snapshot, or an error.
2. The snapshot represents the dataset at offset X and the buffered stream starts at X. If the capture
   happened after writes beyond X, those writes would be in the snapshot *and* in the buffered stream,
   so non-idempotent commands like `INCR` would apply twice. If it happened before, writes in between
   would be lost. Global (all shards paused) makes it one instant.
3. At least peak write throughput (bytes of stream per second) × the longest disconnection you want to
   survive with a partial resync, plus margin. Watch `sync_full` in INFO stats.
4. PSYNC2: the promoted node keeps the old replication ID as `replid2`, valid up to `second_repl_offset`.
   The sibling asks with the old ID and its offset; since that position is in the shared history, the
   new primary answers `+CONTINUE <new id>`.
5. Determinism. If the replica deleted the key on its own clock, an `INCR` arriving from the primary
   (where the key is still alive) would recreate it as 1 instead of applying it to the existing value.
   The replica's state would diverge.
6. A relative TTL would be re-based on the time the replica (or the AOF replay) applies it, which differs
   from the primary's time, so the key would expire later than on the primary.
7. The handler records the target offset in the session and returns without a reply; the connection
   loop awaits the replicas' ACKs and then writes the integer. The parser ends the batch at `WAIT`, so
   nothing pipelined after it runs or replies first.
8. An ACK is a promise that the replica *has* the data (that's what `WAIT` counts). Counting received
   but not yet executed bytes could make `WAIT` succeed for writes that a crashed replica never applied.
9. Network bandwidth or latency, the replica being slower to apply than the primary to produce (CPU,
   GC pauses), or the output buffer limit being too small. Look at offsets over time (`master_repl_offset`
   minus `slave_repl_offset`), `lag` in INFO, GC pause totals, `sync_full`, and the output buffer size.
10. It returns once at least one replica has *acknowledged applying* all writes the client made before
    `WAIT`. It doesn't make the write durable on that replica's disk, doesn't roll anything back on
    timeout, and doesn't prevent a later failover from choosing a replica that never received it.
</details>
