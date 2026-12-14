#!/usr/bin/env bash
# M9: redis-clone vs real Redis, both in Docker (host network), servers and client pinned to separate CPUs.
# usage: benchmarks/scripts/vs-redis.sh [outdir]
#   env: CLONE_IMAGE (redis-clone:dev), REDIS_IMAGE (redis:7.4), SERVER_CPUS (0 / 0-1), CLIENT_CPUS (2-3)
# Writes one CSV per configuration into outdir and prints markdown tables (benchmarks/scripts/vs-redis-report.py).
set -euo pipefail
OUT=${1:-benchmarks/results/raw}; mkdir -p "$OUT"
CLONE_IMAGE=${CLONE_IMAGE:-redis-clone:dev}; REDIS_IMAGE=${REDIS_IMAGE:-redis:7.4}
CLIENT_CPUS=${CLIENT_CPUS:-2-3}; PORT=6801
TESTS=ping_inline,set,get,incr,lpush,rpush,lpop,rpop,sadd,hset,spop,zadd,zpopmin,lrange_100,mset
N1=${N1:-300000}; N16=${N16:-2000000}

stop() { docker rm -f bench-server >/dev/null 2>&1 || true; }
trap stop EXIT
wait_up() { for _ in $(seq 100); do redis-cli -p $PORT ping 2>/dev/null | grep -q PONG && return; sleep 0.1; done; echo "server did not start"; docker logs bench-server; exit 1; }
mem_mb() { docker stats --no-stream --format '{{.MemUsage}}' bench-server | awk '{v=$1; if (v ~ /GiB/) {sub(/GiB/,"",v); v*=1024} else if (v ~ /MiB/) {sub(/MiB/,"",v)} else if (v ~ /KiB/) {sub(/KiB/,"",v); v/=1024}; printf "%.1f", v}'; }

# name | cpus | image | args...
run() {
  local name=$1 cpus=$2 image=$3; shift 3
  stop
  docker run -d --name bench-server --network host --cpuset-cpus "$cpus" "$image" "$@" >/dev/null
  wait_up
  for p in 1 16; do
    local n=$N1; [ $p = 16 ] && n=$N16
    redis-cli -p $PORT flushall >/dev/null
    taskset -c "$CLIENT_CPUS" redis-benchmark -p $PORT -c 50 -n $n --threads 2 -r 100000 -P $p --csv -t $TESTS 2>/dev/null \
      | tr -d '\r' > "$OUT/$name-P$p.csv"
  done
  # Memory in a fresh container: a GC'd heap stays grown after FLUSHALL, so "idle" must be measured
  # before anything ran.
  stop
  docker run -d --name bench-server --network host --cpuset-cpus "$cpus" "$image" "$@" >/dev/null
  wait_up; sleep 2
  local idle; idle=$(mem_mb)
  redis-cli -p $PORT debug populate 1000000 key 16 >/dev/null; sleep 3
  echo "$name,$idle,$(mem_mb)" >> "$OUT/memory.csv"
  stop
}

rm -f "$OUT/memory.csv"
REDIS_ARGS=(redis-server --port $PORT --save "" --appendonly no --enable-debug-command yes --protected-mode no)
CLONE_ARGS=(--port $PORT)
run redis-1core 0 "$REDIS_IMAGE" "${REDIS_ARGS[@]}"
run clone-1core 0 "$CLONE_IMAGE" "${CLONE_ARGS[@]}"
run redis-2core-io-threads 0-1 "$REDIS_IMAGE" "${REDIS_ARGS[@]}" --io-threads 2 --io-threads-do-reads yes
run clone-2core-single 0-1 "$CLONE_IMAGE" "${CLONE_ARGS[@]}"
run clone-2core-sharded 0-1 "$CLONE_IMAGE" "${CLONE_ARGS[@]}" --execution-mode sharded --shards 2 --pipeline-ordering relaxed
python3 "$(dirname "$0")/vs-redis-report.py" "$OUT"
