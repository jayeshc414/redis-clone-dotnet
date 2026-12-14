"""Turns the CSVs written by vs-redis.sh into markdown tables."""
import csv, os, sys

out = sys.argv[1]

def load(name):
    path = os.path.join(out, name + ".csv")
    if not os.path.exists(path):
        return {}
    with open(path) as f:
        return {row["test"].split(" ")[0]: row for row in csv.DictReader(f)}

def k(v):
    return f"{float(v) / 1000:.0f}k"

def table(title, base, others, pipeline):
    b = load(f"{base}-P{pipeline}")
    cols = [(o, load(f"{o}-P{pipeline}")) for o in others]
    print(f"#### {title}, pipeline {pipeline}\n")
    head = "| command | Redis rps | p50 / p99 ms |" + "".join(f" {label} rps | vs Redis | p50 / p99 ms |" for label, _ in [(o.replace('clone-', 'clone '), None) for o in others])
    print(head)
    print("|---|---:|---:|" + "---:|---:|---:|" * len(others))
    for test, row in b.items():
        line = f"| {test} | {k(row['rps'])} | {float(row['p50_latency_ms']):.2f} / {float(row['p99_latency_ms']):.2f} |"
        for _, data in cols:
            r = data.get(test)
            if r is None:
                line += " - | - | - |"
                continue
            ratio = float(r["rps"]) / float(row["rps"])
            line += f" {k(r['rps'])} | {ratio:.2f}x | {float(r['p50_latency_ms']):.2f} / {float(r['p99_latency_ms']):.2f} |"
        print(line)
    print()

for p in (1, 16):
    table("1 core (server pinned to CPU 0)", "redis-1core", ["clone-1core"], p)
for p in (1, 16):
    table("2 cores (Redis with 2 I/O threads)", "redis-2core-io-threads", ["clone-2core-single", "clone-2core-sharded"], p)

mem = os.path.join(out, "memory.csv")
if os.path.exists(mem):
    print("#### Memory (container cgroup usage)\n")
    print("| server | idle MB | 1M keys (16-byte values) MB | bytes per key |")
    print("|---|---:|---:|---:|")
    for name, idle, full in csv.reader(open(mem)):
        per_key = (float(full) - float(idle)) * 1024 * 1024 / 1_000_000
        print(f"| {name} | {float(idle):.0f} | {float(full):.0f} | {per_key:.0f} |")
