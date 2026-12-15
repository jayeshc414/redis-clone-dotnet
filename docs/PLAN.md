# Milestone plan

Each milestone ends with: tests passing locally, a green GitHub Actions run, and a learning note in
`docs/learning/`. A milestone is not started until the previous one is green.

| # | Milestone | Deliverables | Exit criteria |
|---|-----------|--------------|---------------|
| M0 ✅ | Skeleton and CI | Solution layout, central package management, warnings as errors, AOT analyzers on, GitHub Actions (build, test, coverage) | Empty test suite green in CI, coverage artifact uploaded |
| M1 ✅ | RESP protocol | Zero-allocation RESP2/RESP3 frame reader over `ReadOnlySequence<byte>`, command parser (multibulk and inline), `RespWriter` over `IBufferWriter<byte>` that degrades RESP3 types to RESP2, BenchmarkDotNet parser benchmarks | Fuzz-style split-buffer tests (every byte boundary), 0 B allocated per parsed command in benchmarks |
| M2 ✅ | Server core, strings, expiry | `System.IO.Pipelines` TCP server, single-threaded command executor, keyspace with span-keyed lookups, PING/ECHO/INFO/CONFIG/HELLO/SELECT basics, GET/SET (EX/PX/EXAT/PXAT/NX/XX/GET/KEEPTTL), INCR/DECR family, MGET/MSET, DEL/EXISTS, EXPIRE family, TTL/PTTL/PERSIST, lazy plus active expiry | StackExchange.Redis and `redis-cli` compatibility tests pass |
| M3 ✅ | Data types | Lists (LPUSH/RPUSH/LPOP/RPOP/LRANGE/LLEN/LINDEX/LSET/LREM/LTRIM), hashes, sets, sorted sets on a hand-written skip list (ZADD flags, ZRANGE by rank/score, ZRANK, ZSCORE, ZINCRBY, ZREM, ZCARD, ZCOUNT), TYPE/KEYS/SCAN/DBSIZE/FLUSHDB, WRONGTYPE | Unit tests for skip list invariants, data-structure benchmarks |
| M4 ✅ | Pub/sub and transactions | SUBSCRIBE/UNSUBSCRIBE/PSUBSCRIBE/PUBLISH with RESP3 push frames, MULTI/EXEC/DISCARD/WATCH/UNWATCH | Transaction and WATCH abort tests through a real client |
| M5 ✅ | Persistence | Snapshot file (own binary format, CRC64), append-only file with `always`/`everysec`/`no` fsync, multi-part AOF with background rewrite (clone-then-serialize), SAVE/BGSAVE/BGREWRITEAOF, startup recovery | Restart-recovery tests, truncated-AOF tolerance test |
| M6 ✅ | Multi-core | Sharded executor (N shard threads, key-hash routing, cross-shard MGET/MSET/DEL/MULTI), configuration switch, redis-benchmark numbers for single vs sharded | Trade-off write-up with measured numbers |
| M7 ✅ | Native AOT and Docker | AOT publish, startup time and RSS measurements, chiseled/distroless image, CI image build | Image under 30 MB, CI builds it, smoke test runs against the container |
| M8 ✅ | Replication (stretch) | `REPLICAOF`, full sync via snapshot, command stream propagation, `INFO replication`, read-only replicas | Integration test: write on primary, read on replica |
| M9 ✅ | Benchmarks and docs | redis-benchmark comparison against real Redis in Docker, results in `benchmarks/results`, architecture overview, README with numbers | All docs complete |
| M10 ✅ | Blazor dashboard | `src/RedisClone.Dashboard` (.NET 10, Interactive Server) over RESP for any Redis-compatible server: server picker and refresh control; Overview (INFO stats, 60 s throughput chart, p50/p99/max latency, top commands), Keys (SCAN search, view/edit every type, TTL, delete with confirm), Console, Replication (offset/lag cards, REPLICAOF, promote), Config (execution mode, AOF/fsync, save rule, BGSAVE, BGREWRITEAOF) | bUnit component tests, integration tests against real servers, coverage in CI, published-app smoke test, README screenshots and Mac run steps |
| M11 ✅ | Blocking commands | BLPOP/BRPOP/BLMOVE/BRPOPLPUSH/BLMPOP/BZPOPMIN/BZPOPMAX/BZMPOP plus LMPOP/ZMPOP; per-shard FIFO wait queues served from ready keys after each command (after EXEC for transactions); timeouts; nil inside MULTI; disconnect and CLIENT KILL abandon the wait; served pops propagated as LPOP/RPOP/LMOVE/ZPOPMIN/ZPOPMAX | Integration tests on all executors, differential script vs redis-server, redis-cli and StackExchange.Redis tests, AOF and replication of served pops, producer/consumer benchmark vs Redis |
| M12 ✅ | Streams | XADD/XLEN/XRANGE/XREVRANGE/XDEL/XTRIM/XSETID, XREAD with BLOCK, consumer groups (XGROUP, XREADGROUP, XACK, XPENDING, XCLAIM, XAUTOCLAIM), XINFO with lag; chunked entry log; snapshot type 6 (also used by AOF rewrite); deterministic propagation (generated IDs, exact XTRIM, XCLAIM/XGROUP SETID for deliveries); dashboard key browser | Two differential scripts vs redis-server, integration tests on all executors, log unit tests, SAVE/AOF/BGREWRITEAOF restarts, replication, StackExchange.Redis, redis-cli and dashboard tests, benchmark vs Redis |

## Cross-cutting rules

* Target the current LTS: .NET 10.
* Library code compiles with `IsAotCompatible` so trimming/AOT problems fail the build early.
* Every milestone adds a learning note: key concepts, what could break in production, a short quiz.
* Tests run both in-process (fast, deterministic with a fake clock) and over real TCP with real clients.
