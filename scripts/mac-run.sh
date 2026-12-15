#!/usr/bin/env bash
# Sets up and runs redis-clone on a Mac: a server on 6379, a replica on 6380 and the dashboard on
# http://localhost:5080. Run it from the repository root: scripts/mac-run.sh   (Ctrl+C stops everything)
#   DATA=~/redis-clone-data scripts/mac-run.sh   keeps data between runs (AOF in that folder)
set -euo pipefail
cd "$(dirname "$0")/.."

if ! command -v brew >/dev/null; then
  echo "Homebrew is needed first: see https://brew.sh" >&2; exit 1
fi
command -v dotnet >/dev/null && dotnet --list-sdks | grep -q '^10\.' || brew install --cask dotnet-sdk
command -v redis-cli >/dev/null || brew install redis

for port in 6379 6380 5080; do
  if lsof -nP -iTCP:$port -sTCP:LISTEN >/dev/null 2>&1; then
    echo "Port $port is already in use (a Homebrew redis? try: brew services stop redis)" >&2; exit 1
  fi
done

# PublishAot=false: a local run uses the JIT, so the Native AOT compiler package (whose version
# follows the installed SDK, and which NuGet audit may flag on an older SDK) is not needed.
echo "Building (first run restores packages, about a minute)..."
for p in src/RedisClone.Server src/RedisClone.Dashboard; do dotnet build -c Release "$p" -p:PublishAot=false -v quiet -nologo; done

LOGS=$(mktemp -d)
PERSIST=()
if [ -n "${DATA:-}" ]; then mkdir -p "$DATA"; PERSIST=(--appendonly yes --dir "$DATA"); fi
pids=()
cleanup() { kill ${pids[@]+"${pids[@]}"} 2>/dev/null || true; wait 2>/dev/null || true; echo "Stopped. Logs were in $LOGS"; }
trap cleanup EXIT INT TERM

dotnet run -c Release --no-build --project src/RedisClone.Server -- --port 6379 --bind 127.0.0.1 ${PERSIST[@]+"${PERSIST[@]}"} > "$LOGS/server.log" 2>&1 &
pids+=($!)
until redis-cli -p 6379 ping >/dev/null 2>&1; do sleep 0.2; done
dotnet run -c Release --no-build --project src/RedisClone.Server -- --port 6380 --bind 127.0.0.1 --replicaof 127.0.0.1 6379 > "$LOGS/replica.log" 2>&1 &
pids+=($!)
dotnet run -c Release --no-build --project src/RedisClone.Dashboard -- --urls http://localhost:5080 \
  --Dashboard:Servers:0=localhost:6379 --Dashboard:Servers:1=localhost:6380 > "$LOGS/dashboard.log" 2>&1 &
pids+=($!)
until curl -s -o /dev/null http://localhost:5080; do sleep 0.5; done

# A little sample data so the key browser has something to show.
redis-cli -p 6379 set hello world >/dev/null
redis-cli -p 6379 xadd orders '*' item book qty 2 >/dev/null
redis-cli -p 6379 xgroup create orders shipping 0 >/dev/null 2>&1 || true

echo
echo "Running:"
echo "  server     redis-cli -p 6379"
echo "  replica    redis-cli -p 6380"
echo "  dashboard  http://localhost:5080"
echo "Logs: $LOGS. Press Ctrl+C to stop all three."
open http://localhost:5080 2>/dev/null || true
wait
