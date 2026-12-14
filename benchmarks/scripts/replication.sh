#!/usr/bin/env bash
# M8: cost of replication on the primary, replica lag, full and partial resync times.
# usage: benchmarks/scripts/replication.sh <server-binary> [label]
#   works for redis-clone and for a real redis-server (same flags and INFO fields).
set -euo pipefail
BIN=${1:?binary}; LABEL=${2:-$(basename "$BIN")}
P=6501; R1=6502; R2=6503
WORK=$(mktemp -d); trap 'for p in $P $R1 $R2; do redis-cli -p $p shutdown nosave >/dev/null 2>&1 || true; done; rm -rf "$WORK"' EXIT
EXTRA=(); [[ "$BIN" == *redis-server* ]] && EXTRA=(--save "" --appendonly no --repl-diskless-sync no --enable-debug-command yes)
start() { local port=$1; shift; mkdir -p "$WORK/$port"; "$BIN" --port "$port" --dir "$WORK/$port" "${EXTRA[@]}" "$@" > "$WORK/$port.log" 2>&1 &
  for _ in $(seq 100); do redis-cli -p "$port" ping 2>/dev/null | grep -q PONG && return; sleep 0.1; done; echo "no server on $port"; exit 1; }
info() { redis-cli -p "$1" info replication | tr -d '\r' | grep "^$2:" | cut -d: -f2; }
stat() { redis-cli -p "$1" info stats | tr -d '\r' | grep "^$2:" | cut -d: -f2; }
now_ms() { date +%s%3N; }
stop() { redis-cli -p "$1" shutdown nosave >/dev/null 2>&1 || true; for _ in $(seq 100); do redis-cli -p "$1" ping >/dev/null 2>&1 || return 0; sleep 0.1; done; }
gcp() { redis-cli -p "$1" info memory | tr -d '\r' | grep '^gc_total_pause_ms:' | cut -d: -f2 || true; }
wait_up() { for _ in $(seq 6000); do [ "$(info "$1" master_link_status)" = up ] && return; sleep 0.01; done; echo "link never came up"; exit 1; }
# ms until the replica's offset equals the primary's, measured right after a write burst
lag_ms() { local t0; t0=$(now_ms); local target; target=$(info $P master_repl_offset)
  for _ in $(seq 100000); do [ "$(info "$1" slave_repl_offset)" -ge "$target" ] && break; done; echo $(( $(now_ms) - t0 )); }
rps() { redis-benchmark -p $P -q -c 50 -n "$1" --threads 2 -r 1000000 "${@:2}" | tr '\r' '\n' | grep -oE '[0-9.]+ requests per second' | head -1 | cut -d' ' -f1 | cut -d. -f1; }

start $P
echo "### $LABEL"
echo
echo "| replicas | SET P1 rps | SET P16 rps | lag after P16 burst (ms) | GC pause during run, primary / replica (ms) |"
echo "|---:|---:|---:|---:|---:|"
row() {
  local n=$1 g0 r0="" p1 p16 lag="-" gc="-"
  g0=$(gcp $P)
  if [ "$n" -gt 0 ]; then r0=$(gcp $R1); fi
  p1=$(rps 200000 -t set -P 1); p16=$(rps 2000000 -t set -P 16)
  if [ "$n" -gt 0 ]; then lag=$(lag_ms $R1); fi
  if [ -n "$g0" ]; then gc="$(( $(gcp $P) - g0 ))"; if [ -n "$r0" ]; then gc="$gc / $(( $(gcp $R1) - r0 ))"; fi; fi
  echo "| $n | $p1 | $p16 | $lag | $gc |"
}
row 0
start $R1 --replicaof 127.0.0.1 $P; wait_up $R1; row 1
start $R2 --replicaof 127.0.0.1 $P; wait_up $R2; row 2
stop $R2; stop $R1

redis-cli -p $P flushall >/dev/null; redis-cli -p $P debug populate 1000000 key 16 >/dev/null
t0=$(now_ms); start $R1 --replicaof 127.0.0.1 $P; wait_up $R1; full=$(( $(now_ms) - t0 ))
[ "$(redis-cli -p $R1 dbsize)" = 1000000 ] || { echo "replica has $(redis-cli -p $R1 dbsize) keys"; exit 1; }
pid=$(redis-cli -p $R1 info server | tr -d '\r' | grep ^process_id: | cut -d: -f2); rss=$(( $(grep VmRSS /proc/"$pid"/status | awk '{print $2}') / 1024 ))
id=$(redis-cli -p $P client list | grep -E 'flags=S' | head -1 | sed -E 's/^id=([0-9]+).*/\1/')
before=$(stat $P sync_partial_ok); t0=$(now_ms); redis-cli -p $P client kill id "$id" >/dev/null
redis-benchmark -p $P -q -n 20000 -t set -r 1000000 -P 16 >/dev/null
for _ in $(seq 3000); do [ "$(stat $P sync_partial_ok)" -gt "$before" ] && break; sleep 0.01; done
partial=$(( $(now_ms) - t0 )); wait_up $R1
echo
echo "| full sync of 1M keys (start replica → link up) | replica RSS after | partial resync after link kill + 20k writes |"
echo "|---:|---:|---:|"
echo "| ${full} ms | ${rss} MB | ${partial} ms (sync_partial_ok=$(stat $P sync_partial_ok), sync_full=$(stat $P sync_full)) |"
