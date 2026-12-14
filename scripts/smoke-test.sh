#!/usr/bin/env bash
# End-to-end smoke test of a running server with the real redis-cli and redis-benchmark.
# usage: scripts/smoke-test.sh [port]
set -euo pipefail
PORT=${1:-6379}
cli() { redis-cli -p "$PORT" "$@"; }
expect() { local want=$1; shift; local got; got=$(cli "$@" | tr '\n' ' ' | sed 's/ $//')
  if [ "$got" != "$want" ]; then echo "FAIL: $* => '$got' (expected '$want')"; exit 1; fi; echo "ok: $*"; }

for _ in $(seq 100); do cli ping 2>/dev/null | grep -q PONG && break; sleep 0.1; done
expect "PONG" ping
expect "OK" set smoke:s hello
expect "hello" get smoke:s
expect "11" incrby smoke:n 11
expect "2" rpush smoke:l a b
expect "a b" lrange smoke:l 0 -1
expect "1" hset smoke:h f v
expect "2" zadd smoke:z 1 one 2 two
expect "one 1 two 2" zrange smoke:z 0 -1 withscores
expect "1" sadd smoke:set m
expect "OK" debug populate 10000 smoke:pop 8
expect "10006" dbsize
printf 'MULTI\nINCR smoke:n\nGET smoke:n\nEXEC\n' | cli | tr '\n' ' ' | grep -q "OK QUEUED QUEUED 12 12" && echo "ok: multi/exec"
cli info server | grep -q "redis_version:" && echo "ok: info"
expect "Background saving started" bgsave
redis-benchmark -p "$PORT" -q -n 20000 -c 20 -t set,get,incr,lpush,lpop -P 8 | tr '\r' '\n' | grep -E "requests per second"
echo "smoke test passed"
