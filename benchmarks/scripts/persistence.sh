#!/usr/bin/env bash
# M5 persistence measurements: snapshot capture pause / write time, and AOF fsync policy overhead.
# usage: benchmarks/scripts/persistence.sh <path-to-redis-clone-binary> [keys]
set -euo pipefail
BIN=${1:?binary}; KEYS=${2:-1000000}; PORT=6395
DATA=$(mktemp -d)
trap 'redis-cli -p $PORT shutdown nosave >/dev/null 2>&1 || true; rm -rf "$DATA"' EXIT
up() { for _ in $(seq 100); do redis-cli -p $PORT ping 2>/dev/null | grep -q PONG && return; sleep 0.1; done; echo "server did not start"; exit 1; }
start() { "$BIN" --port $PORT --dir "$DATA" "$@" > "$DATA/log" 2>&1 & up; }
stop() { redis-cli -p $PORT shutdown nosave >/dev/null 2>&1 || true; sleep 0.5; }
info() { redis-cli -p $PORT info persistence | tr -d '\r' | grep -E "^$1:" | cut -d: -f2; }
wait_bg() { while [ "$(info rdb_bgsave_in_progress)" != 0 ] || [ "$(info aof_rewrite_in_progress)" != 0 ]; do sleep 0.05; done; }

echo "## Snapshot of $KEYS string keys (16-byte values)"
start
redis-cli -p $PORT debug populate "$KEYS" key 16 >/dev/null
for i in 1 2 3; do
  redis-cli -p $PORT bgsave >/dev/null; t0=$(date +%s%N); wait_bg; t1=$(date +%s%N)
  echo "BGSAVE run $i: capture pause $(( $(info rdb_last_capture_pause_usec) / 1000 )) ms, background write $(( (t1 - t0) / 1000000 )) ms"
done
t0=$(date +%s%N); redis-cli -p $PORT save >/dev/null; t1=$(date +%s%N)
echo "SAVE (blocking): $(( (t1 - t0) / 1000000 )) ms, file $(stat -c %s "$DATA/dump.rcdb") bytes"
redis-cli -p $PORT config set appendonly yes >/dev/null; wait_bg
redis-cli -p $PORT bgrewriteaof >/dev/null; t0=$(date +%s%N); wait_bg; t1=$(date +%s%N)
echo "BGREWRITEAOF: capture pause $(( $(info rdb_last_capture_pause_usec) / 1000 )) ms, total $(( (t1 - t0) / 1000000 )) ms"
stop
t0=$(date +%s%N); start --appendonly yes; t1=$(date +%s%N)
echo "Restart from AOF (base+incr): $(( (t1 - t0) / 1000000 )) ms incl. process start; $(grep loaded "$DATA/log")"
stop

echo; echo "## SET throughput by appendfsync policy (redis-benchmark -c 50 -n 200000 -d 16)"
for mode in off no everysec always; do
  rm -rf "$DATA"/*
  if [ $mode = off ]; then start --appendonly no; else start --appendonly yes --appendfsync $mode; fi
  for P in 1 16; do
    rps=$(redis-benchmark -p $PORT -q -t set -c 50 -n 200000 -r 100000 -d 16 -P $P | tr '\r' '\n' | grep -oE '[0-9.]+ requests per second' | cut -d' ' -f1)
    echo "appendonly=$mode P=$P: $rps rps"
  done
  stop
done
