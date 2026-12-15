#!/usr/bin/env bash
# M12: streams, redis-clone vs Redis, with redis-benchmark.
# usage: benchmarks/scripts/streams.sh <server-binary> [label] [extra server args...]
#   works for redis-clone and for a real redis-server (same flags and INFO fields).
set -euo pipefail
BIN=${1:?binary}; LABEL=${2:-$(basename "$BIN")}; shift $(( $# >= 2 ? 2 : 1 ))
P=6701; N=${N:-200000}
WORK=$(mktemp -d); trap 'redis-cli -p $P shutdown nosave >/dev/null 2>&1 || true; rm -rf "$WORK"' EXIT
EXTRA=(); [[ "$BIN" == *redis-server* ]] && EXTRA=(--save "" --appendonly no)
"$BIN" --port $P --dir "$WORK" "${EXTRA[@]}" "$@" > "$WORK/server.log" 2>&1 &
for _ in $(seq 100); do redis-cli -p $P ping 2>/dev/null | grep -q PONG && break; sleep 0.1; done
r() { redis-cli -p $P "$@"; }
rps() { redis-benchmark -p $P -q -c 50 "$@" 2>/dev/null | tr '\r' '\n' | grep -oE '[0-9.]+ requests per second' | tail -1 | cut -d. -f1; }
now_ms() { date +%s%3N; }
rss_mb() { local pid; pid=$(r info server | tr -d '\r' | grep ^process_id: | cut -d: -f2); echo $(( $(grep VmRSS /proc/"$pid"/status | awk '{print $2}') / 1024 )); }

echo "### $LABEL"
echo
echo "| operation | P1 rps | P16 rps |"
echo "|---|---:|---:|"
row() { local name=$1; shift; r flushall >/dev/null; [ -n "${SETUP:-}" ] && eval "$SETUP"
  local p1; p1=$(rps -n "$N" "$@"); r flushall >/dev/null; [ -n "${SETUP:-}" ] && eval "$SETUP"
  echo "| $name | $p1 | $(rps -n $(( N * 5 )) -P 16 "$@") |"; }
fill() { redis-benchmark -p $P -q -c 10 -n 100000 -P 64 XADD s '*' field value >/dev/null 2>&1; }
row "XADD s * f v" XADD s '*' field value
row "XADD s MAXLEN ~ 1000 * f v" XADD s MAXLEN '~' 1000 '*' field value
SETUP=fill row "XRANGE s - + COUNT 10 (100k entries)" XRANGE s - + COUNT 10
SETUP=fill row "XREVRANGE s + - COUNT 10" XREVRANGE s + - COUNT 10
SETUP=fill row "XREAD COUNT 10 STREAMS s 0" XREAD COUNT 10 STREAMS s 0
SETUP="fill; r xgroup create s g 0 >/dev/null" row "XREADGROUP COUNT 1 (delivery + PEL insert)" XREADGROUP GROUP g c COUNT 1 STREAMS s '>'

# Blocking handoff: 50 group consumers wait in XREADGROUP BLOCK while 10 producers XADD.
r flushall >/dev/null; r xgroup create q g '$' mkstream >/dev/null
t0=$(now_ms)
redis-benchmark -p $P -q -c 50 -n $(( N - 100 )) XREADGROUP GROUP g c COUNT 1 BLOCK 5000 STREAMS q '>' >/dev/null 2>&1 &
cpid=$!
redis-benchmark -p $P -q -c 10 -n "$N" XADD q '*' job payload >/dev/null 2>&1
wait $cpid
ms=$(( $(now_ms) - t0 ))
echo
echo "| blocking XREADGROUP ← XADD, 50 consumers / 10 producers | entries/s | pending after |"
echo "|---|---:|---:|"
echo "| | $(( (N - 100) * 1000 / ms )) | $(r xpending q g | head -1) |"

# Memory: 1M entries of two small fields.
r flushall >/dev/null; base=$(rss_mb)
redis-benchmark -p $P -q -c 10 -n 1000000 -P 64 XADD m '*' sensor 42 >/dev/null 2>&1
echo
echo "| 1M entries (XADD m * sensor 42) | XLEN | RSS growth |"
echo "|---|---:|---:|"
echo "| | $(r xlen m) | $(( $(rss_mb) - base )) MB |"
