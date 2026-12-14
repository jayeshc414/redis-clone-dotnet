#!/usr/bin/env bash
# M6: single-threaded executor vs sharded executor (strict and relaxed pipeline ordering).
# usage: benchmarks/scripts/sharding.sh <path-to-redis-clone-binary> [max-shards]
# Prints a markdown table plus the CPU used by the shard threads, to show whether execution is the bottleneck.
set -euo pipefail
BIN=${1:?binary}; MAX=${2:-4}; PORT=6396
up() { for _ in $(seq 100); do redis-cli -p $PORT ping 2>/dev/null | grep -q PONG && return; sleep 0.1; done; echo "no server"; exit 1; }
stop() { redis-cli -p $PORT shutdown nosave >/dev/null 2>&1 || true; sleep 0.5; }
trap stop EXIT
rps() { local n=$1; shift; redis-benchmark -p $PORT -q -c 50 -n "$n" --threads 2 "$@" | tr '\r' '\n' | grep -oE '[0-9.]+ requests per second' | head -1 | cut -d' ' -f1 | cut -d. -f1; }
# CPU seconds (user+sys) consumed so far by the shard threads of the server process
shard_cpu() { local pid; pid=$(pgrep -f "redis-clone --port $PORT" | head -1); local t=0
  for d in /proc/"$pid"/task/*; do if grep -q '^redis-shard' "$d/comm" 2>/dev/null; then
    read -r -a f < "$d/stat"; t=$(( t + f[13] + f[14] )); fi; done; echo "$t"; }
populate() {
  for i in $(seq 0 63); do printf 'RPUSH list:%012d %s\r\n' "$i" "$(seq -s ' ' 1 1000)"; done | redis-cli -p $PORT > /dev/null
  redis-cli -p $PORT mset k1 a k2 b k3 c k4 d "{t}1" a "{t}2" b "{t}3" c "{t}4" d > /dev/null
}

echo "| executor | SET P1 | GET P1 | SET P16 | GET P16 | shard-thread CPU during GET P16 | LPOS 1000-elem list P16 (CPU-bound) | MGET 4 keys cross-shard P1 | MGET 4 keys {tagged} P1 |"
echo "|---|---:|---:|---:|---:|---:|---:|---:|---:|"
for cfg in "single" $(seq 2 "$MAX") $(seq 2 "$MAX" | sed 's/$/r/'); do
  case "$cfg" in
    single) args=(--execution-mode single); label="single thread" ;;
    *r) args=(--execution-mode sharded --shards "${cfg%r}" --pipeline-ordering relaxed); label="sharded x${cfg%r}, relaxed" ;;
    *) args=(--execution-mode sharded --shards "$cfg"); label="sharded x$cfg" ;;
  esac
  "$BIN" --port $PORT "${args[@]}" > /dev/null 2>&1 &
  up; populate
  set_p1=$(rps 300000 -t set -r 1000000 -P 1); get_p1=$(rps 300000 -t get -r 1000000 -P 1)
  set_p16=$(rps 3000000 -t set -r 1000000 -P 16)
  c0=$(shard_cpu); t0=$(date +%s%N)
  get_p16=$(rps 3000000 -t get -r 1000000 -P 16)
  c1=$(shard_cpu); t1=$(date +%s%N)
  cpu=$(( (c1 - c0) * 1000000000 / (t1 - t0) ))  # clock ticks are 1/100 s, so ticks per second = % of one core
  lpos=$(rps 1000000 -r 64 -P 16 lpos 'list:__rand_int__' nope)
  mget_x=$(rps 200000 -P 1 mget k1 k2 k3 k4); mget_t=$(rps 200000 -P 1 mget '{t}1' '{t}2' '{t}3' '{t}4')
  echo "| $label | $set_p1 | $get_p1 | $set_p16 | $get_p16 | ${cpu}% | $lpos | $mget_x | $mget_t |"
  stop
done
