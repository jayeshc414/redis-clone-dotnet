# redis-clone-dotnet

A Redis-compatible key-value server written in modern .NET (10, LTS), built as a deep dive into
memory, async I/O and performance. See [docs/PLAN.md](docs/PLAN.md) for the milestone plan.

## Run it in Docker

```bash
docker build -t redis-clone .
docker run -d -p 6379:6379 -v redis-clone-data:/data redis-clone --appendonly yes
redis-cli ping
```

The image is ~26 MB: a 3.6 MB Native AOT binary on Ubuntu chiseled `runtime-deps` (non-root, no shell).

## Replication

```bash
redis-clone --port 6379 &
redis-clone --port 6380 --replicaof 127.0.0.1 6379 &   # or: redis-cli -p 6380 REPLICAOF 127.0.0.1 6379
redis-cli -p 6379 set k v && redis-cli -p 6379 wait 1 1000 && redis-cli -p 6380 get k
redis-cli -p 6380 replicaof no one                     # promote
```

Asynchronous PSYNC2-style replication: full sync from a snapshot, a backlog for partial resync,
failover without a full resync for sibling replicas, `WAIT`, `ROLE`, `INFO replication`, read-only
replicas that never expire keys on their own. See [docs/learning/M8-replication.md](docs/learning/M8-replication.md).
