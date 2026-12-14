# M3 – Data types: lists, hashes, sets, sorted sets

## What was built

* Lists on a ring-buffer `Deque<T>`; hashes on `Dictionary<byte[],byte[]>`; sets on `HashSet<byte[]>`;
  sorted sets on a hand-written **skip list with spans** plus a member → score dictionary.
* ~75 commands including ZADD with NX/XX/GT/LT/CH/INCR, unified ZRANGE (rank/BYSCORE/BYLEX, REV,
  LIMIT), ZUNIONSTORE/ZINTERSTORE with WEIGHTS/AGGREGATE, set algebra, LPOS, LMOVE.
* **Differential tests**: identical scripts run against the real `redis-server` and against us, and the
  raw replies must match. They found two real divergences on the first run.

## Key concepts

**Skip list with spans.** Each node has a random height (P = 1/4, max 32). Each forward link stores
its *span*, the number of level-0 nodes it jumps over. Searching for an element and summing spans on
the way gives its rank in O(log n); walking down by spans finds the element at rank k in O(log n).
ZRANK, ZRANGE by index, ZCOUNT (rank(last) − rank(first) + 1) and ZREMRANGEBYRANK all build on that.
Why not a balanced tree? Similar expected complexity, much simpler code (no rotations), trivial
in-order range iteration via level 0 plus a backward pointer, and rank needs only spans rather than
subtree sizes maintained through rotations.

**Two indexes, one member array.** The dictionary gives O(1) ZSCORE and existence checks; the skip
list gives order. Both reference the *same* `byte[]` for a member, so memory isn't doubled.

**In-place score update.** ZINCRBY by a small delta usually keeps the node between its neighbours;
then only the score changes, with no delete and re-insert. Redis does the same.

**Allocation-aware data layout.** Merging two per-node arrays into one `Link[]` cut allocations by 25%.
The remaining gap to a red-black tree is pointer chasing: (node → level array → next node). A further
step would inline the first two levels into the node object.

**Ring buffer vs linked list.** O(1) push/pop at both ends *and* O(1) LINDEX, contiguous memory for
LRANGE, and no 48-byte node per element. LINSERT/LREM in the middle are O(n) memmoves, shifting the
shorter side. Redis' quicklist (linked list of packed arrays) is a middle ground for huge lists.

**Empty collections don't exist.** Popping the last element deletes the key (`DeleteIfEmpty`), so
EXISTS/TYPE/KEYS behave like Redis and empty containers don't leak memory.

**Validate before mutating.** ZADD parses every score before touching the set; LMOVE checks the
destination's type before popping. A command either fully applies or not at all, which matters for
AOF replay and replication.

**Deterministic propagation.** SPOP is random, so it is propagated as `SREM key <popped members>`.
ZADD INCR and INCRBYFLOAT propagate the resulting value rather than the delta, so a replica's
floating-point arithmetic can never drift from the primary's.

**Span-keyed lookups everywhere.** `Dictionary`/`HashSet.GetAlternateLookup<ReadOnlySpan<byte>>`
means HGET/SISMEMBER/ZSCORE probe with the network bytes; a field or member is only copied when it
is actually stored.

**Small-collection SCAN.** HSCAN/SSCAN/ZSCAN return everything with cursor 0. That is legal (COUNT is
a hint) and is exactly what Redis does for listpack-encoded collections. A stable cursor over a .NET
dictionary would need `KeyTable`'s machinery.

**Differential testing finds what unit tests can't.** The first run found (1) APPEND must turn an
`embstr` into `raw` encoding, and (2) on mixed-score sorted sets Redis' lex range does a head/tail
pre-check (`zslIsInLexRange`), so even its "undefined" behaviour is reproducible. It also showed
version drift between Redis 7.0 and 7.2 (ZRANK WITHSCORE; `%.17g` vs shortest double formatting).

## Numbers (`benchmarks/results/m3-data-structures.md`)

* ZRANK on 100k members: ~1 µs (skip list) vs ~3 ms (BCL SortedSet view count).
* Skip list insert is ~2.6x slower than `SortedSet<T>`: the price of spans and pointer chasing.
* Worst single insert while growing to 2M keys: KeyTable 1.6–3.5 ms vs Dictionary 40–49 ms.
* Deque LINDEX/push: 14x faster than `LinkedList<T>`.

## What could break in production

* **O(n) commands on big collections**: SMEMBERS/HGETALL/LRANGE 0 -1 on millions of elements block
  the executor and build huge replies. SPOP/SRANDMEMBER copy the set to an array (O(n)) because
  `HashSet` can't be sampled.
* **Big keys and memory**: a 10M-member zset is ~10M nodes + level arrays + dictionary entries; GC
  marking time grows with object count. Redis' listpack encodings exist to keep small collections compact.
* **Lex ranges on mixed scores** are undefined (in Redis too). Clients relying on them get surprises.
* **Floating point**: scores are IEEE doubles; `inf - inf` and `inf * 0` produce NaN, which ZADD
  rejects and aggregation clamps to 0, matching Redis.

## Quiz

1. How does a span let you compute ZRANK in O(log n)? What has to happen to spans on insert?
2. Why does Redis (and this server) keep both a dictionary and a skip list for sorted sets?
3. Why is SPOP propagated as SREM? Name another command that needs a deterministic rewrite.
4. Why did merging `Forward[]` and `Span[]` reduce allocations, and what still makes the skip list slower than a red-black tree?
5. When is returning cursor 0 from HSCAN on the first call correct?
6. ZADD fails on the third score of `ZADD k 1 a 2 b x c`. What must the set look like afterwards?

<details><summary>Answers</summary>

1. Summing spans along the search path counts how many level-0 nodes were skipped. On insert every
   update[i] link is split: the new node takes `update[i].span − (rank[0] − rank[i])` and update[i]
   gets `rank[0] − rank[i] + 1`; links above the new node's height grow by 1.
2. O(1) score lookup by member, and O(log n) ordered/rank operations. Neither alone gives both.
3. It's random; replaying SPOP would pop different members. INCRBYFLOAT (propagated as SET with the
   result), and EXPIRE/SET EX (propagated as absolute PEXPIREAT/PXAT).
4. One array instead of two per node (3 → 2 objects). Each hop still dereferences the level array then
   the next node: two potential cache misses versus one per tree level.
5. When the whole collection fits in the reply. COUNT is only a hint, and the guarantee (every element
   present for the whole iteration is returned) holds trivially.
6. Unchanged (or non-existent): all scores are validated before any mutation.
</details>
