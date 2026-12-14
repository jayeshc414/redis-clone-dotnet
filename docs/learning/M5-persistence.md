# M5 – Persistence: snapshots and a multi-part AOF

## What was built

* **Snapshots** (`dump.rcdb`): a checksummed, RDB-like binary format. `SAVE`, `BGSAVE`, `LASTSAVE`, `save`
  rules ("3600 1 300 100") checked in the cron, and a final save on shutdown when rules are configured.
  `SHUTDOWN [NOSAVE|SAVE]` is supported.
* **Append-only file**: Redis-7-style multi-part AOF in `appendonlydir/`: a manifest, one BASE (snapshot
  format, like `aof-use-rdb-preamble yes`) and INCR files of RESP commands. Supports `appendfsync
  always|everysec|no`, `BGREWRITEAOF`, automatic rewrite on growth, `CONFIG SET appendonly yes|no` at
  runtime, and `aof-load-truncated`.
* **Recovery**: AOF wins over the snapshot at startup. A first start with `appendonly yes` seeds the AOF
  from an existing snapshot. A torn final write is cut off, and an incomplete `MULTI` is discarded as a unit.
* **Correctness plumbing**: expired keys are logged as `DEL`. Relative TTLs, `SPOP`, `INCRBYFLOAT` and
  `ZINCRBY` were already propagated as deterministic commands in M2/M3, and that now matters. `MISCONF`
  write refusal when the AOF can't be written or the last background save failed. `INFO persistence`.
  `DEBUG POPULATE`.
* **Tests**: format roundtrip, corruption and truncation, capture isolation, AOF replay with transactions,
  manifest validation (including path traversal), and full restart cycles on real servers. The workload
  includes random commands, a rewrite under concurrent writes, a simulated crash with a torn write,
  enabling AOF at runtime, and snapshot vs AOF precedence.

## Key concepts

### Snapshot without fork()
Redis forks. The child sees a frozen copy of memory through copy-on-write pages, and the parent keeps
serving. .NET has no safe `fork()`: the runtime is multi-threaded, and only the forking thread survives in
the child. So a snapshot here has two phases:

1. **Capture** on the executor, with every client paused. Walk the key table and copy *references* into
   flat arrays. Value `byte[]`s are never mutated in place (`APPEND` and `SETRANGE` allocate new arrays),
   so sharing them is safe. Integer-encoded strings and collections, which *are* mutated in place, are
   flattened into the capture.
2. **Serialise** on a background thread with no access to live structures, then `fsync`, `rename`, and
   fsync the directory.

The pause is O(keys + elements): about 120–160 ns/key, so ~150 ms per million keys
(`benchmarks/results/m5-persistence.md`). I measured the first version at 230–400 ms. Slimming the
captured struct from 80 to 32 bytes, pre-sizing lists, and replacing a `yield` iterator with a direct
bucket walk roughly halved it. What remains is pointer chasing, about 3 cache misses per key.
The next step would be an **incremental, versioned snapshot** in the style of Dragonfly. Serialise a few
buckets per turn. Put a write barrier before any write to a bucket that hasn't been serialised yet, and
serialise that bucket first. That gives point-in-time consistency with no long pause, but it needs a hook
on every mutation path.

### The crash-safe file dance
`DurableFile.WriteAtomic`: write `temp-…`, `fsync` the file, `rename(2)` it over the target, then
**fsync the directory**. The rename is atomic: readers see the old file or the new one, never half of one.
Without the directory fsync, a power cut can lose the rename even though the data blocks are on disk.
.NET has no API for that last step, so it is a small `LibraryImport` of `open`, `fsync` and `close`.

### Multi-part AOF and why rewrite needs no buffer
Redis before 7 kept an "AOF rewrite buffer". While the child wrote the new AOF, the parent buffered every
new command and appended the buffer at the end, which doubled memory traffic. Redis 7 and this server
instead do:

1. On the executor: **switch appends to a new INCR file**, publish an interim manifest
   (old BASE + old INCRs + new INCR, still a complete history), and capture the dataset. The switch and the
   capture happen at the same instant, so the capture holds everything before it and the new INCR holds
   everything after.
2. In the background: write the capture as the new BASE, then atomically publish the final manifest
   `{new BASE, new INCR}`, then delete the old files.

A crash at any point leaves a manifest that describes a complete, consistent history.

### When is a write durable? Turns and group commit
Commands only append to an in-memory buffer. At the end of a **turn**, before any reply of that turn is
released, the buffer is written with one `pwrite`, and under `always` it's fsynced. This is Redis'
`beforeSleep`. It guarantees a client never sees `+OK` for a write the AOF didn't get.
* `always` + per-client turns: one fsync (~100 µs) per client batch, so 9.6k rps.
* **Group commit**: the executor runs up to 256 queued batches in one turn, does one fsync for all of them,
  then releases all the replies. Result: 27–48k rps, 3–5x. It is enabled only when there's an fsync to
  amortise (`WantsGroupCommit`). Without one, holding replies hurt pipelining more than the saved `pwrite`
  calls helped. I measured both.
* `everysec`: a background thread fsyncs once a second. It doesn't hold the writer lock during the fsync,
  because fsync can stall for seconds on a busy disk. SafeHandle ref-counting keeps the descriptor alive if
  a rewrite switches files mid-fsync. On a crash you lose up to ~1 s of acknowledged writes.
* `no`: the OS flushes when it chooses (Linux: ~30 s of dirty pages).

### Determinism of the log
Replaying the AOF must produce the same state at any time and on any machine:
* `SET k v EX 10` is logged as `SET k v PXAT <absolute>`, and `EXPIRE` as `PEXPIREAT`.
* `SPOP` is logged as `SREM` of the members actually popped, and `INCRBYFLOAT` as `SET` of the result,
  since float formatting and replay must agree bit for bit.
* Keys that expire are logged as `DEL`. The loader still uses the real clock, so a key that expired while
  the server was down is dropped on load, as a primary does.
* `MULTI … EXEC` is logged as a unit (M4). A truncated transaction is discarded, never half applied.

### Torn writes and `aof-load-truncated`
A crash can leave half a command at the end of the last INCR file. If `aof-load-truncated` is `yes`
(default), the loader replays up to the last complete command and truncates the file there. Appending
then continues cleanly, and a test checks the exact byte length. If it's `no`, startup fails, like
`redis-check-aof` asking for a human. Corruption *in the middle* (bad RESP) is always fatal, because
silently skipping data would be worse.

## What could break in production

* **Capture pause at scale.** At 10M keys a BGSAVE or rewrite freezes all clients for about 1.5 s.
  Automatic save rules and auto-rewrite then cause periodic latency spikes. Mitigations: an incremental
  snapshot, replicas doing the persistence, or sharding (M6) so each shard captures a smaller slice.
* **Disk full / EIO.** AOF writes fail, so `MISCONF` refuses writes (stop-writes-on-error) instead of
  acknowledging writes that won't survive. Reads keep working. Recovery is automatic once a write succeeds.
* **fsync latency spikes** under `always` turn directly into request latency for every client in the turn.
  Under `everysec`, Redis delays writes if an fsync is stuck for >2 s; we don't (a known gap).
* **AOF growth** between rewrites, e.g. INCR on one key a million times. The auto-rewrite thresholds
  (100% growth, 64 MB minimum) bound it, but a rewrite itself costs a capture pause.
* **Restore time.** 1M keys load in ~1 s. A big AOF of tiny commands loads more slowly than the same data
  as a BASE snapshot, which is why rewrites matter for recovery time, not only disk space.
* **Clock jumps.** A primary whose wall clock jumps forward expires keys early, and the AOF faithfully
  logs the `DEL`s.
* **Durability ≠ replication.** `always` survives a process crash and a power cut (if the disk honours
  flushes), but not losing the machine. That's M8's job.

## Quiz

1. Why can't this server just call `fork()` like Redis, and what does it do instead?
2. Why is it safe to share value `byte[]`s between the capture and the live dataset, but not an
   integer-encoded `RedisString` or a `RedisList`?
3. List the four steps of a crash-safe file replacement and what goes wrong if each is skipped.
4. During `BGREWRITEAOF`, where does a write that arrives mid-rewrite end up, and why is no rewrite
   buffer needed?
5. What is the interim manifest for?
6. Why must AOF data be written before the replies of the same turn are sent?
7. What is group commit, and why is it only turned on under `appendfsync always`?
8. Why are `SET … EX` and `SPOP` rewritten before they're logged?
9. The last INCR file ends with `*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhal`. What happens at startup with
   `aof-load-truncated yes`, and what if the same garbage were in the middle of the file?
10. A server with 5M keys and `save 60 1000` shows 1 s latency spikes every minute. Explain them and give
    two fixes.

<details><summary>Answers</summary>

1. `fork()` in a multi-threaded runtime copies only the calling thread: the GC, thread pool and finalizer
   don't exist in the child, so managed code there can deadlock. Instead: capture references on the
   executor (short pause), then serialise on a background thread.
2. Byte arrays are never written after being stored (writes allocate new arrays). `INCR` mutates a
   RedisString's long field in place, and list or set operations mutate the collection, so those are
   flattened into the capture.
3. Write temp (otherwise a crash leaves a half-written file under the real name), fsync the file
   (otherwise the rename may hit disk before the data, giving a zero-length or garbage file), rename
   (atomic switch), fsync the directory (otherwise the rename itself can be lost on power failure).
4. In the new INCR file: appends were switched to it in the same executor step as the capture. The capture
   becomes the new BASE, so BASE + new INCR is complete and nothing is copied twice.
5. If the process crashes while the new BASE is being written, the interim manifest (old BASE + all INCRs
   including the new one) still describes the full history.
6. Otherwise a client could get `+OK`, the process could crash before the write reached the file, and an
   acknowledged write would be lost (or, under `always`, wouldn't be on disk).
7. One fsync for many clients' batches: run all queued work, fsync once, then release all their replies.
   Without an fsync per turn there's nothing expensive to amortise, and holding replies only adds latency.
8. Replay must be deterministic: a relative TTL depends on when replay happens, and SPOP is random. The log
   records the outcome (absolute deadline, the members removed).
9. The file is replayed up to the last complete command, truncated at that offset, and the server starts.
   In the middle of the file it's a format error and startup fails: silently skipping data would corrupt
   the dataset.
10. Each automatic BGSAVE capture walks 5M keys (~0.75 s at ~150 ns/key). Fixes: snapshot less often or on
    a replica, use AOF instead, shard the keyspace, or implement an incremental snapshot.
</details>
