#!/usr/bin/env bash
# M11: blocking commands, redis-clone vs Redis. Consumers park in BLPOP/BZPOPMIN/BLMOVE while producers
# push; both run as redis-benchmark processes at once, so throughput = elements handed over per second.
# usage: benchmarks/scripts/blocking.sh <server-binary> [label] [extra server args...]
#   works for redis-clone and for a real redis-server (same flags).
set -euo pipefail
BIN=${1:?binary}; LABEL=${2:-$(basename "$BIN")}; shift $(( $# >= 2 ? 2 : 1 ))
P=6601; N=${N:-200000}
WORK=$(mktemp -d); trap 'redis-cli -p $P shutdown nosave >/dev/null 2>&1 || true; rm -rf "$WORK"' EXIT
EXTRA=(); [[ "$BIN" == *redis-server* ]] && EXTRA=(--save "" --appendonly no)
"$BIN" --port $P --dir "$WORK" "${EXTRA[@]}" "$@" > "$WORK/server.log" 2>&1 &
for _ in $(seq 100); do redis-cli -p $P ping 2>/dev/null | grep -q PONG && break; sleep 0.1; done
bench() { redis-benchmark -p $P -q "$@" 2>/dev/null | tr '\r' '\n' | grep -E 'requests per second' | tail -1; }
rps_of() { grep -oE '[0-9.]+ requests per second' <<<"$1" | cut -d. -f1; }
p50_of() { grep -oE 'p50=[0-9.]+' <<<"$1" | cut -d= -f2; }
now_ms() { date +%s%3N; }

# ZADD of a random member that is already in the set adds nothing, so producers make N elements but
# consumers take only N-100: a rare collision (~2.5 expected with -r 2e9, redis-benchmark's -r is a
# 32-bit int) can't leave consumers waiting. The 5 s consumer timeout is only a further safety net.
# consumers-command | producer-command, run together; prints elements/s over the wall time plus consumer p50.
handoff() {
  local name=$1 cc=$2 pc=$3 consume=$4 produce=$5
  redis-cli -p $P flushall >/dev/null
  local t0 out; t0=$(now_ms)
  # shellcheck disable=SC2086
  bench -c "$cc" -n $(( N - 100 )) $consume > "$WORK/consumer.out" &
  local cpid=$!
  # shellcheck disable=SC2086
  bench -c "$pc" -n "$N" -r 2000000000 $produce >/dev/null
  wait $cpid; out=$(cat "$WORK/consumer.out")
  local ms=$(( $(now_ms) - t0 ))
  echo "| $name | $cc / $pc | $(( (N - 100) * 1000 / ms )) | $(p50_of "$out") | $(redis-cli -p $P info clients | tr -d '\r' | grep ^blocked_clients: | cut -d: -f2) |"
}

echo "### $LABEL"
echo
echo "| scenario | consumers / producers | elements/s | consumer p50 (ms) | blocked after |"
echo "|---|---:|---:|---:|---:|"
handoff "BLPOP ← RPUSH" 50 10 "BLPOP q 5" "RPUSH q __rand_int__"
handoff "BLPOP ← RPUSH (1 waiter)" 1 1 "BLPOP q 5" "RPUSH q __rand_int__"
handoff "BZPOPMIN ← ZADD" 50 10 "BZPOPMIN z 5" "ZADD z __rand_int__ m:__rand_int__"
handoff "BLMOVE a→b ← RPUSH" 50 10 "BLMOVE {q}a {q}b LEFT RIGHT 5" "RPUSH {q}a __rand_int__"
echo
# The non-blocking fast path: data is always there, so the blocking command costs what its plain pop does.
redis-cli -p $P flushall >/dev/null
redis-benchmark -p $P -q -n 1000000 -P 64 -c 10 RPUSH full x >/dev/null 2>&1
fast_b=$(rps_of "$(bench -c 50 -n 500000 BLPOP full 0)"); fast_p=$(rps_of "$(bench -c 50 -n 500000 LPOP full)")
echo "| data already present, 50 clients | BLPOP rps | LPOP rps |"
echo "|---|---:|---:|"
echo "| | $fast_b | $fast_p |"
