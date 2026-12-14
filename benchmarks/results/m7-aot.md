# M7 – Native AOT vs JIT, and the Docker image

Machine: 4 vCPU shared VM, .NET 10. JIT = `dotnet redis-clone.dll` (framework-dependent, tiered PGO on);
AOT = `dotnet publish -r linux-x64` with `PublishAot`, `OptimizationPreference=Speed`, `StripSymbols`.
Two runs each; `redis-benchmark -c 50 --threads 2`, GET P16 over 1M populated keys.

| build | start → first PONG | RSS idle | RSS with 1M keys (16-byte values) | SET P1 | GET P16 |
|---|---:|---:|---:|---:|---:|
| JIT | 110–123 ms | 41 MB | 318 MB | 52–63k | 664–727k |
| Native AOT | **12–19 ms** | **10 MB** | 282 MB | 60–66k | 665–887k |

| artifact | size |
|---|---:|
| AOT executable (stripped) | 3.6 MB |
| Docker image (`runtime-deps:10.0-noble-chiseled` + binary) | **25.7 MB** |
| `sdk:10.0-noble-aot` build image (not shipped) | 1.94 GB |

Observations:
* AOT wins clearly on startup (~8x) and idle memory (~4x): no JIT, no IL or metadata for the whole
  framework, no tiering data. That's what matters for containers, autoscaling and sidecars.
* Steady-state throughput is the same or slightly better with AOT here. Dynamic PGO (JIT only) can
  sometimes beat AOT's static code on hot virtual or interface calls. This server is built around
  sealed types, spans and structs, which AOT compiles well, so there's little for PGO to devirtualise.
* At 1M keys both use ~270–300 bytes per key. The data, not the runtime, dominates. See M9 for the
  comparison with Redis' memory per key.
