# M1 – RESP protocol: zero-allocation parsing

## What was built

* `CommandParser`: parses client requests (RESP arrays of bulk strings, plus inline commands) out of a
  `ReadOnlySequence<byte>` straight from `PipeReader`, into a reusable `RequestBatch`.
* `RespReader`: a general RESP2 + RESP3 frame reader (all 15 types, attributes, nesting limit) with a
  non-allocating `TrySkip` and a materialising `TryRead`. Used by tests and later by replication.
* `RespWriter`: one writer whose methods express *RESP3 intent* (map, set, double, null, push) and
  downgrade to RESP2 encodings when the client has not sent `HELLO 3`.
* `PooledBufferWriter` / `ByteArena`: `ArrayPool`-backed output buffer and bump allocator.

## Key concepts

**`ReadOnlySequence<byte>` and why parsers must handle segments.** `System.IO.Pipelines` hands you a
linked list of pooled buffers (segments). A frame can straddle two segments at any byte, so every
parse function must be correct for every split point. The tests check exactly that: every prefix of a
valid frame returns `Incomplete` without consuming anything, and every two-segment split (and one
byte per segment) yields the same result.

**Stateless re-parse instead of a state machine.** On `Incomplete` the parser consumes nothing and the
connection calls `AdvanceTo(consumed: start, examined: end)`, so the pipe will not wake us until more
bytes arrive. The next attempt starts again from the beginning of the frame. This is much simpler than
a resumable state machine. The cost is re-scanning headers, but payloads are never scanned or copied
while incomplete: `reader.Remaining < length + 2` is checked before touching the payload.

**Zero-copy arguments.** An argument in a single segment becomes `ReadOnlyMemory<byte>` sliced from the
pipe's own buffer: no copy, no allocation. This is only safe because the connection does not call
`AdvanceTo` until the whole batch has executed. That is a lifetime contract between parser, executor
and connection, and anything that keeps an argument longer (MULTI queues, SET values stored in the
keyspace) must copy it. Arguments that straddle a segment boundary are copied into a `ByteArena`,
which is reset once per batch.

**Span fast path.** `SequenceReader<T>` is convenient but tracks segment position on every call. When the
buffer is a single segment (the common case) the parser switches to plain `ReadOnlySpan<byte>` indexing,
which halved the cost per pipelined command (105 → 49 ns). Keep the general path for correctness and
specialise the hot case.

**Hand-written integer parsing.** RESP lengths are strict ASCII decimal. `Utf8Parser` and `long.Parse`
accept things RESP doesn't (whitespace, `+`), so a ten-line loop with overflow checks is both stricter
and faster. Header lines are capped at 32 bytes, so a client cannot make us scan megabytes looking for
`\r`.

**Protocol limits are security.** 512 MB per bulk string, 1M args per command, 64 KB inline lines and a
nesting depth of 64 in the general reader. Without them one malicious client can make the server
allocate unbounded memory or overflow the stack through recursion.

**One writer, two protocols.** Handlers call `WriteMapHeader(n)`; RESP2 receives `*2n`. Handlers call
`WriteNull()`; RESP2 receives `$-1`, RESP3 `_`. This keeps the version check out of every command.

**Pooling with a retain limit.** `PooledBufferWriter.Reset` returns an oversized array to the pool. Without
that, a single huge `LRANGE` reply would leave several megabytes pinned for that connection's lifetime.

## Numbers

See `benchmarks/results/m1-protocol.md`: 0 B allocated per parsed command, around 50 ns per pipelined
command and 80 ns for a standalone SET on a 2.3 GHz Xeon VM.

## What could break in production

* **Lifetime bugs.** If any code keeps an argument `ReadOnlyMemory<byte>` after `AdvanceTo`, the pipe
  reuses that memory and the stored value silently changes. This is the most dangerous class of bug
  in this design. Every place that stores client data must copy it (`ToArray()`).
* **Quadratic re-parse.** A command with 1M small arguments arriving in many small reads is re-parsed
  from the start on each read: O(n²) header scanning. Redis keeps parser state across reads for this
  reason. A mitigation would be a resumable multibulk state when `count` is large.
* **Slow-loris memory.** A client can send `$536870912\r\n` and trickle the bytes; the pipe buffers up to
  512 MB for that client. Production servers need per-client query buffer limits
  (`client-query-buffer-limit`) and the pipe's `pauseWriterThreshold`.
* **Inline commands from the internet.** Redis disables inline commands that look like HTTP (`POST`,
  `Host:`) to defeat cross-protocol attacks from browsers. We don't (yet).

## Quiz

1. Why does the parser return `Incomplete` without consuming any bytes, and what must the connection
   pass to `PipeReader.AdvanceTo` in that case?
2. A `GET` argument is a slice of the pipe buffer. Why is that safe for `GET` but not for storing the
   value of a `SET`?
3. What is the worst-case input for a stateless re-parse strategy, and how does Redis avoid it?
4. Why is the `ByteArena` reset per batch rather than per command?
5. In RESP2, what does a client receive for `WriteMapHeader(3)` and for `WriteDouble(1.5)`?
6. Why is nesting depth limited in `RespReader` but not in `CommandParser`?

<details><summary>Answers</summary>

1. The frame is incomplete and re-parsing will start from its first byte. `AdvanceTo(buffer.Start, buffer.End)`:
   nothing consumed, everything examined, so `ReadAsync` waits for new data instead of spinning.
2. `GET` only reads the argument during execution, before `AdvanceTo`. A stored value outlives the
   batch and the memory is reused by the pipe, so it must be copied.
3. A huge multibulk delivered in tiny chunks: O(n²). Redis keeps `multibulklen` and `bulklen` in the
   client struct and resumes.
4. Every argument in the batch must stay valid until the batch has executed and replies are written.
5. `*6\r\n` followed by six elements, and `$3\r\n1.5\r\n`.
6. Requests are always flat (an array of bulk strings), so there is no recursion; the general reader
   recurses on nested aggregates, and unbounded nesting would overflow the stack.
</details>
