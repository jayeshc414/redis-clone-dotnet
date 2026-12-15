# M12 – Streams vs Redis

Machine: a 4 vCPU shared VM. The server and `redis-benchmark` ran on the same box. Script:
`N=100000 benchmarks/scripts/streams.sh <binary> [label] [server args]`.

* P1 rows use 50 clients, N requests, no pipelining. P16 rows use 5×N requests with 16-command pipelines.
* Read rows run on a stream pre-filled with 100,000 entries.
* The XREADGROUP row delivers one new entry per call and adds it to the pending list (PEL), until the
  100k entries are used up. In the P16 row only the first 100k of the 500k calls deliver anything; the
  rest find nothing new and return an empty reply.
* The blocking row runs 50 consumers parked in `XREADGROUP … BLOCK 5000 … >` and 10 producers doing
  `XADD` at the same time. "entries/s" is entries handed over divided by the wall time.
  "pending after" checks that every delivered entry is in the group's PEL.
* "RSS growth" is the server's resident memory after 1,000,000 `XADD m * sensor 42` minus before.

### redis-clone (Native AOT, single executor)

| operation | P1 rps | P16 rps |
|---|---:|---:|
| XADD s * f v | 88967 | 632111 |
| XADD s MAXLEN ~ 1000 * f v | 82034 | 988142 |
| XRANGE s - + COUNT 10 (100k entries) | 67476 | 330250 |
| XREVRANGE s + - COUNT 10 | 72780 | 346500 |
| XREAD COUNT 10 STREAMS s 0 | 66844 | 192529 |
| XREADGROUP COUNT 1 (delivery + PEL insert) | 66934 | 228623 |

| blocking XREADGROUP ← XADD, 50 consumers / 10 producers | entries/s | pending after |
|---|---:|---:|
| | 30634 | 99900 |

| 1M entries (XADD m * sensor 42) | XLEN | RSS growth |
|---|---:|---:|
| | 1000000 | 47 MB |

### redis-clone (Native AOT, 4 shards)

| operation | P1 rps | P16 rps |
|---|---:|---:|
| XADD s * f v | 86355 | 660501 |
| XADD s MAXLEN ~ 1000 * f v | 88809 | 946969 |
| XRANGE s - + COUNT 10 (100k entries) | 63131 | 327868 |
| XREVRANGE s + - COUNT 10 | 72463 | 330906 |
| XREAD COUNT 10 STREAMS s 0 | 71942 | 207125 |
| XREADGROUP COUNT 1 (delivery + PEL insert) | 73855 | 231160 |

| blocking XREADGROUP ← XADD, 50 consumers / 10 producers | entries/s | pending after |
|---|---:|---:|
| | 28616 | 99900 |

| 1M entries (XADD m * sensor 42) | XLEN | RSS growth |
|---|---:|---:|
| | 1000000 | 60 MB |

### Redis 7.0.15

| operation | P1 rps | P16 rps |
|---|---:|---:|
| XADD s * f v | 110619 | 793650 |
| XADD s MAXLEN ~ 1000 * f v | 122249 | 726744 |
| XRANGE s - + COUNT 10 (100k entries) | 104493 | 245700 |
| XREVRANGE s + - COUNT 10 | 97751 | 221926 |
| XREAD COUNT 10 STREAMS s 0 | 99108 | 227066 |
| XREADGROUP COUNT 1 (delivery + PEL insert) | 92506 | 536480 |

| blocking XREADGROUP ← XADD, 50 consumers / 10 producers | entries/s | pending after |
|---|---:|---:|
| | 35948 | 99900 |

| 1M entries (XADD m * sensor 42) | XLEN | RSS growth |
|---|---:|---:|
| | 1000000 | 10 MB |

## Reading the numbers

1. **Small commands, no pipelining: Redis is about 20–30% faster.** The same gap appears in every other
   milestone (see `m9-vs-redis.md`): it is the per-request cost of the transport and parser, not stream code.
2. **Pipelined range reads: the clone is about 35–50% faster** (XRANGE 330k vs 246k, XREVRANGE 346k vs
   222k). An entry here is an ID plus an array of field and value byte arrays, so a reply copies ready-made
   bulk strings. Redis decodes each entry out of a listpack (delta-encoded IDs, fields compared against
   the master entry) before it writes the reply.
3. **XADD with approximate trimming is faster than Redis at P16** (≈970k vs 727k). `MAXLEN ~` here
   drops whole 100-entry chunks from the front of the log, which costs O(1) per chunk.
4. **XREADGROUP at P16 is less than half of Redis** (≈230k vs 536k). Only the first 100k calls
   deliver anything. Each of those allocates a `PendingEntry` and inserts it into two sorted sets (the
   group PEL and the consumer PEL). It also builds two propagated commands, an `XCLAIM` of 14 arguments and an
   `XGROUP SETID`, and formats the IDs and numbers for them as new byte arrays. Redis keeps both PELs in
   radix trees keyed by the 16-byte ID, and shares the argument objects it propagates. Pooling the
   propagated argument arrays is the obvious next step. The calls that find nothing exit before any of
   this, but they still look up the group and consumer and update its seen time.
5. **Blocking handoff is about 15% behind Redis** (≈30k vs 36k entries/s). Each served waiter
   re-runs its handler and propagates an `XCLAIM` plus `XGROUP SETID` pair, so replicas rebuild the PEL exactly.
6. **Memory is the real gap: 47 MB vs 10 MB for 1M small entries.** Redis packs about 100 entries
   into one listpack node of a radix tree. IDs are stored as deltas from the node's master ID, and field names
   equal to the master entry's are stored as a flag. Here every entry is a `StreamEntry` object with
   its own field array, about 48 bytes of headers before any data. Sharing field-name arrays with the
   previous entry (added in this milestone) cut 84 MB to 47 MB. Going further means encoding each chunk
   into one byte buffer, as Redis does, at the cost of decoding on read (and losing point 2).
7. **Sharded mode** is on par with single mode for one hot stream: every command for that key runs on
   one shard, so there is no parallelism to gain, only the hop cost.
