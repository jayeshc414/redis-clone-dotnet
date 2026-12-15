# redis-clone-dotnet

A Redis-compatible key-value server in modern .NET (10, LTS), written to go deep on memory,
async I/O and performance, and to be explainable line by line. Real clients work against it unchanged:
StackExchange.Redis, `redis-cli` (including `--pipe`, `--scan` and `--replica`) and `redis-benchmark`.

* **Protocol**: zero-allocation RESP2/RESP3 parser over `ReadOnlySequence<byte>` (0 B per command,
  ~49 ns per pipelined GET), pooled buffers, RESP3 → RESP2 downgrade in the writer.
* **Network**: `System.IO.Pipelines` socket transport (Kestrel-style receive/send loops), pipelining,
  backpressure, allocation-free await of the executor via a reusable `IValueTaskSource`.
* **Data**: strings (int encoding), lists (ring-buffer deque), hashes, sets (O(1) random access),
  sorted sets on a **hand-written skip list** with rank spans; a keyspace hash table with
  **incremental rehash** and resize-safe SCAN; lazy plus adaptive active expiry.
* **Commands**: ~150, including GET/SET (EX/PX/EXAT/PXAT/NX/XX/GET/KEEPTTL), INCR family, MGET/MSET,
  EXPIRE family, SCAN family, list/hash/set/sorted-set commands, pub/sub (+ patterns, RESP3 pushes),
  MULTI/EXEC/WATCH, blocking pops (BLPOP/BRPOP/BLMOVE/BLMPOP/BZPOPMIN/BZPOPMAX/BZMPOP with FIFO
  fairness, timeouts and exact propagation), INFO/CONFIG/CLIENT/HELLO/COMMAND, persistence and
  replication commands.
* **Streams**: XADD (auto/partial IDs, MAXLEN/MINID trimming, exact or approximate), XRANGE/XREVRANGE,
  XREAD with BLOCK, XDEL/XTRIM/XSETID, consumer groups (XGROUP, XREADGROUP, XACK, XPENDING, XCLAIM,
  XAUTOCLAIM) and XINFO with Redis 7 lag tracking. Persisted in snapshots and AOF, replicated as
  deterministic commands, and shown in the dashboard key browser.
* **Concurrency**: Redis' single-threaded executor *or* a shared-nothing sharded executor
  (key-hash routing, ordered barriers for cross-shard commands, scatter/gather MGET/MSET/DEL).
* **Persistence**: snapshots (own format, CRC64) and a Redis-7-style multi-part AOF with background
  rewrite and group commit; crash/restart recovery tests.
* **Replication**: PSYNC2-style primary/replica with full and partial resync, failover without
  full resync, `WAIT`, read-only replicas.
* **Shipping**: Native AOT (3.6 MB binary, 12–19 ms startup), 26 MB distroless Docker image.
* **Dashboard**: a Blazor app for any Redis-compatible server: live throughput and latency, a key
  browser and editor (streams and their consumer groups included), a console, replication controls and persistence settings.

## Quick start

```bash
# Docker
docker build -t redis-clone .
docker run -d -p 6379:6379 -v redis-clone-data:/data redis-clone --appendonly yes
redis-cli ping

# or from source (.NET 10 SDK)
dotnet run -c Release --project src/RedisClone.Server -- --port 6379
dotnet publish src/RedisClone.Server -c Release -r linux-x64 -o out   # Native AOT binary: out/redis-clone
```

Common options (all also settable with `CONFIG SET` where Redis allows it): `--port`, `--bind`,
`--execution-mode single|sharded`, `--shards N`, `--pipeline-ordering strict|relaxed`, `--appendonly
yes`, `--appendfsync always|everysec|no`, `--save "900 1 300 10"`, `--dir`, `--requirepass`,
`--replicaof host port`.

### Replication

```bash
redis-clone --port 6379 &
redis-clone --port 6380 --replicaof 127.0.0.1 6379 &   # or: redis-cli -p 6380 REPLICAOF 127.0.0.1 6379
redis-cli -p 6379 set k v && redis-cli -p 6379 wait 1 1000 && redis-cli -p 6380 get k
redis-cli -p 6380 replicaof no one                     # promote
```

## Dashboard

`src/RedisClone.Dashboard` is a Blazor Server app that connects to any Redis-compatible server over
RESP (redis-clone or real Redis). Pick the server and refresh interval in the top bar.

| Overview | Keys |
|---|---|
| ![Overview: ops/s, clients, memory, keys, 60 s throughput chart, latency bars, top commands](docs/screenshots/overview.png) | ![Keys: SCAN search, type badges, TTL, hash editor](docs/screenshots/keys.png) |
| **Console** | **Replication** |
| ![Console: terminal with history and redis-cli style replies](docs/screenshots/console.png) | ![Replication: primary and replica cards with offset and lag](docs/screenshots/replication.png) |
| **Config** | **Narrow screens** |
| ![Config: execution mode, AOF, fsync, snapshot rule, BGSAVE, BGREWRITEAOF](docs/screenshots/config.png) | ![Phone layout: the sidebar stacks above the content](docs/screenshots/narrow.png) |

### Run the server and dashboard on a Mac

The quick way: `scripts/mac-run.sh` from the repository root installs what is missing (with
Homebrew), builds, and starts a server on 6379, a replica on 6380 and the dashboard on
http://localhost:5080, with some sample data. Ctrl+C stops all three. Add `DATA=~/redis-clone-data` in
front to keep data between runs. Or by hand:

```bash
# once: the .NET 10 SDK (and redis-cli, handy for poking at the server)
brew install --cask dotnet-sdk
brew install redis            # optional: only for redis-cli / redis-benchmark
git clone https://github.com/jayeshc414/redis-clone-dotnet && cd redis-clone-dotnet

# terminal 1: the server (Ctrl+C to stop)
dotnet run -c Release --project src/RedisClone.Server -- --port 6379 --bind 127.0.0.1

# terminal 2: a replica, if you want something on the Replication page
dotnet run -c Release --project src/RedisClone.Server -- --port 6380 --bind 127.0.0.1 --replicaof 127.0.0.1 6379

# terminal 3: the dashboard, then open http://localhost:5080
dotnet run -c Release --project src/RedisClone.Dashboard -- \
  --urls http://localhost:5080 --Dashboard:Servers:0=localhost:6379 --Dashboard:Servers:1=localhost:6380
```

`--bind 127.0.0.1` keeps the servers private to your Mac (the default, `0.0.0.0`, listens on every
interface and makes macOS ask whether to accept incoming connections). Apple Silicon and Intel both work: the server and dashboard run on the
JIT here. A Native AOT binary for macOS needs `-r osx-arm64` (or `osx-x64`) and the Xcode command-line
tools. Other settings: `--Dashboard:RefreshSeconds=2`, `--Dashboard:Password=…` (sent with AUTH).
The dashboard has no login of its own, so keep it on localhost or behind an authenticating proxy.

## Performance against Redis

Both servers in Docker on the same pinned CPUs, `redis-benchmark -c 50`, 3-byte values, no persistence.
Full tables with p50/p99 latency for 15 commands: [benchmarks/results/m9-vs-redis.md](benchmarks/results/m9-vs-redis.md).

| 2 cores, pipeline 16 (ops/s) | Redis 7.4 (2 I/O threads) | redis-clone (single executor) | ratio |
|---|---:|---:|---:|
| GET | 999k | 888k | 0.89× |
| SET | 1142k | 614k | 0.54× |
| INCR | 999k | 1000k | 1.00× |
| LPUSH | 1332k | 1332k | 1.00× |
| LPOP | 1332k | 1600k | 1.20× |
| HSET | 999k | 1000k | 1.00× |
| ZADD | 347k | 258k | 0.74× |
| LRANGE_100 | 307k | 470k | 1.53× |
| MSET (10 keys) | 296k | 363k | 1.23× |

| other measurements | Redis | redis-clone |
|---|---:|---:|
| unpipelined (P1) GET / SET, 2 cores | 200k / 200k | 100k / 92k |
| memory per key, 1M small strings | 94 B | 263–297 B |
| replication: partial resync / full sync of 1M keys | 61 ms / 2.7 s | 66 ms / 1.3 s |
| startup (Native AOT) / idle RSS | – | 12–19 ms / 10 MB |
| Docker image | 170 MB (`redis:7.4`) | 26 MB |

In short: pipelined throughput is at or near Redis for most commands. Unpipelined it's about half,
because each round trip hops between an I/O thread and the executor thread (Redis does both on one
thread). Memory per key is about 3× Redis' because the .NET object layout costs 3–4 heap objects per
key. Both are analysed in the results and [architecture](docs/ARCHITECTURE.md) docs.

## How it works

[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) follows a command from socket to reply and covers the
storage, executor, persistence and replication designs, with the main trade-offs and their measured
costs.

Each milestone has a learning note: key concepts, what could break in production, and a short quiz.

| milestone | note | results |
|---|---|---|
| M1 RESP protocol | [M1-resp-protocol](docs/learning/M1-resp-protocol.md) | [parser/writer benchmarks](benchmarks/results/m1-protocol.md) |
| M2 server core, strings, expiry | [M2-server-core](docs/learning/M2-server-core.md) | [baseline](benchmarks/results/m2-baseline.md) |
| M3 data types, skip list | [M3-data-types](docs/learning/M3-data-types.md) | [data structures](benchmarks/results/m3-data-structures.md) |
| M4 pub/sub, transactions | [M4-pubsub-transactions](docs/learning/M4-pubsub-transactions.md) | [pub/sub](benchmarks/results/m4-pubsub.md) |
| M5 persistence | [M5-persistence](docs/learning/M5-persistence.md) | [snapshots, AOF, group commit](benchmarks/results/m5-persistence.md) |
| M6 multi-core | [M6-sharding](docs/learning/M6-sharding.md) | [single vs sharded](benchmarks/results/m6-sharding.md) |
| M7 Native AOT, Docker | [M7-native-aot-docker](docs/learning/M7-native-aot-docker.md) | [AOT vs JIT](benchmarks/results/m7-aot.md) |
| M8 replication | [M8-replication](docs/learning/M8-replication.md) | [replication vs Redis](benchmarks/results/m8-replication.md) |
| M9 benchmarking | [M9-benchmarking](docs/learning/M9-benchmarking.md) | [vs Redis in Docker](benchmarks/results/m9-vs-redis.md) |
| M10 dashboard | [M10-dashboard](docs/learning/M10-dashboard.md) | [screenshots](docs/screenshots) |
| M11 blocking commands | [M11-blocking](docs/learning/M11-blocking.md) | [producer/consumer handoff vs Redis](benchmarks/results/m11-blocking.md) |
| M12 streams | [M12-streams](docs/learning/M12-streams.md) | [streams vs Redis](benchmarks/results/m12-streams.md) |

The milestone plan is in [docs/PLAN.md](docs/PLAN.md).

## Testing

```bash
dotnet test -c Release          # needs redis-server and redis-cli on PATH for the compatibility suites
```

560 tests. Coverage (Microsoft.Testing.Platform code coverage, measured at M10): 90.5% of lines and 82.9% of branches for
the server, 95.4% of lines and 85.3% of branches for the dashboard.

* **Unit tests**: parser at every byte boundary, skip list invariants, keyspace rehash and SCAN
  guarantees, expiry with a fake clock, snapshot/AOF formats, backlog ring.
* **Differential tests**: the same command scripts run against this server and a real `redis-server`,
  and the replies must match byte for byte (strings, lists, hashes, sets, sorted sets, expiry, transactions,
  pub/sub, blocking pops, streams and consumer groups, errors).
* **Real clients**: StackExchange.Redis and `redis-cli` suites, including pipe mode and replica mode.
* **Recovery and replication**: restart and simulated-crash recovery, truncated AOF, full and partial
  resync, failover, replica expiry semantics, all repeated on the sharded executor.
* **Blocking commands**: FIFO order between waiters, timeouts, MULTI, disconnects and CLIENT KILL,
  pipelining behind a blocked command, chained BLMOVE wake-ups, and served pops surviving AOF restarts
  and reaching replicas, on all three executors.
* **Streams**: entry-log unit tests against a naive model, blocking XREAD/XREADGROUP (FIFO, `$`,
  group destroyed while waiting), claims and lag, stream workloads surviving SAVE, AOF and
  BGREWRITEAOF restarts, full sync and live replication, StackExchange.Redis, `redis-cli` and
  dashboard tests.
* **Dashboard**: bUnit component tests against a fake client that records every command, and the same
  components rendered against real in-process servers (edit keys, transactions in the console, CONFIG
  SET, add a replica and promote it).
* **CI** (GitHub Actions): build with warnings as errors, tests with coverage, Native AOT publish and
  smoke tests (single, sharded, replication), a published-dashboard smoke test, Docker image build with a < 30 MB size gate and a container
  restart-persistence check.

## Benchmarks

```bash
dotnet run -c Release --project bench/RedisClone.Benchmarks       # BenchmarkDotNet: parser, data structures
benchmarks/scripts/vs-redis.sh                                     # vs real Redis, both in Docker
benchmarks/scripts/sharding.sh out/redis-clone                     # single vs sharded executor
benchmarks/scripts/persistence.sh out/redis-clone                  # snapshot / AOF costs
benchmarks/scripts/replication.sh out/redis-clone                  # replication cost, lag, resync
benchmarks/scripts/blocking.sh out/redis-clone                     # blocking pops: producer/consumer handoff
benchmarks/scripts/streams.sh out/redis-clone                      # streams: XADD/XRANGE/XREADGROUP, memory
```

## Limitations

No Lua scripting, cluster mode, ACLs, TLS, keyspace notifications or eviction
(`maxmemory`). Blocking commands and multi-stream XREAD/XREADGROUP must keep all their keys on one shard in sharded mode (use a `{tag}`). A stream entry takes about 5× the memory it does in Redis (no listpack packing). Snapshots use their own format, so RDB files and replication with real
`redis-server` instances aren't interchangeable. See the "what could break in production" sections of
the learning notes for the operational limits.
