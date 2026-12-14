# M7 – Native AOT and a 26 MB container

## What was built

* `PublishAot` for the server: `dotnet publish src/RedisClone.Server -c Release -r linux-x64` produces a
  3.6 MB self-contained native executable that needs only glibc and libm. The library projects were
  already marked `IsAotCompatible` from M0, with warnings as errors, so there were no AOT surprises.
* A multi-stage `Dockerfile`: build in `sdk:10.0-noble-aot` (which has clang and lld for the native link),
  run in `runtime-deps:10.0-noble-chiseled` (distroless Ubuntu: no shell, no package manager, non-root
  user 1654). Image: **25.7 MB**. `/data` is a volume owned by the app user, `SIGTERM` gives a clean
  shutdown with a final fsync and save, and an optional BuildKit secret takes an extra CA bundle for builds
  behind a TLS-intercepting proxy (never stored in a layer).
* `scripts/smoke-test.sh`: the real `redis-cli` and `redis-benchmark` against a running server.
* CI job `aot-docker`: AOT publish, smoke test of the native binary in single and sharded mode, Docker
  build, a < 30 MB size gate, and a container smoke test including persistence across `docker restart`.
* Found and fixed: `DEBUG POPULATE` keys were not in the AOF (the command didn't mark itself dirty). The
  container restart test showed it.

## Key concepts

### What Native AOT actually does
The ILCompiler compiles all reachable IL to machine code at publish time and links it with a small runtime
(GC, thread pool, type system) into one executable. It works from a whole-program view: anything not
statically reachable is trimmed away. That's why the binary is 3.6 MB rather than a 70 MB framework, and
why startup needs no JIT (12–19 ms to first PONG vs 110–123 ms).

### What AOT forbids, and why this codebase didn't notice
* **No runtime code generation**: no `Reflection.Emit`, no compiled expression trees, no loading of
  assemblies at runtime.
* **Reflection only on what the compiler can see**: `Type.GetType(string)` over arbitrary names or
  reflection-based JSON serializers produce trimming warnings (`IL2026`, `IL3050`). Fixes are source
  generators or `[DynamicallyAccessedMembers]`.
* **Generic virtual methods over value types** may need instantiations the compiler can't predict.

The server uses none of these: commands are a static table of delegates, the protocol is hand-written over
spans, and the snapshot format is hand-written binary. `IsAotCompatible=true` on every library project
turns on the trim and AOT analyzers at *build* time, and with `TreatWarningsAsErrors` an AOT-hostile
change fails the normal build, long before anyone publishes.
`[LibraryImport]` (M5's directory fsync) is source-generated P/Invoke marshalling: no runtime IL stubs,
so it's AOT-safe, unlike classic `[DllImport]` with complex marshalling.

### JIT vs AOT performance
* JIT advantages: **tiered dynamic PGO** profiles the running program and recompiles hot methods with
  inlined guarded devirtualisation and hot/cold splitting. It can also use the exact CPU's instruction set
  (AVX-512 on the machine at hand), while AOT targets a baseline (x64-v1 plus opportunistic checks)
  unless you pass `IlcInstructionSet`.
* AOT advantages: no warm-up, smaller working set, predictable latency from the first request, no
  JIT threads competing for CPU at startup.
* Here throughput came out equal or better with AOT. The hot paths are sealed classes, structs and spans
  with few interface calls, which is the code shape where static compilation loses nothing.

### Container image anatomy
| layer | why |
|---|---|
| `runtime-deps:*-chiseled` (20 MB) | glibc, libgcc/libstdc++, ca-certificates, tzdata, a passwd file with a non-root user. No shell, so `docker exec sh` fails by design: less attack surface, fewer CVE scanner hits. |
| the binary (3.6 MB) | everything else. |

`FROM scratch` would need a statically linked binary. glibc doesn't support full static linking well
(NSS, `dlopen`); musl (`linux-musl-x64`, Alpine) can be made static, but its allocator and DNS behave
differently. Chiseled glibc is the pragmatic floor at ~26 MB.

### Build-layer caching
Copy only `*.csproj`, `Directory.*.props` and `global.json` first, then `dotnet restore`, then copy the
sources. A code change then reuses the cached restore layer. The SDK image is 1.9 GB but never ships:
only the final stage's layers do.

### Signals and PID 1
In a container the server is PID 1. The kernel doesn't apply default signal handlers to PID 1, so an
unhandled `SIGTERM` is ignored and `docker stop` waits 10 s before sending `SIGKILL` (which loses AOF data
under `everysec`). `PosixSignalRegistration` handles `SIGTERM` and `SIGINT`: stop accepting, drain
connections, fsync the AOF, final save if configured, exit 0. Measured `docker stop`: 242 ms, exit code 0.

## What could break in production

* **Architecture**: the image is linux-x64 only. arm64 (Graviton, Apple silicon) needs a second
  `-r linux-arm64` publish and a multi-arch manifest, and cross-compiling AOT needs the target's linker
  toolchain.
* **Volume permissions**: `/data` belongs to UID 1654. Mounting a host directory owned by another UID makes
  snapshot and AOF writes fail (`MISCONF` from M5).
* **Debugging without a shell**: no `sh`, `ps` or `strace` in the image. Use an ephemeral debug container
  sharing the process namespace (`kubectl debug`), plus the separate `.dbg` symbols file that publish
  writes (stripped from the image).
* **Memory limits**: the GC sizes itself from the cgroup limit. With a 256 MB limit and 1M keys
  (≈280 MB), you get OOM kills. `maxmemory` and eviction are not implemented.
* **Startup with big data**: a 12 ms process start is irrelevant if loading a 10M-key AOF takes 10 s.
  Readiness probes must wait for the load.
* **Baseline CPU target**: AOT code assumes a conservative instruction set, so pinning `IlcInstructionSet`
  to your fleet's CPUs can win a few percent, but the binary then crashes on older hosts.

## Quiz

1. Why does a Native AOT binary start ~8x faster and use ~4x less idle memory than the JIT version?
2. Name three things that break under Native AOT and how you'd fix each.
3. How did this repository make sure AOT problems show up in `dotnet build`, not just at publish time?
4. Why is `[LibraryImport]` preferred over `[DllImport]` for AOT?
5. When can the JIT version be *faster* than AOT, and why didn't that happen here?
6. Why is the final image built on `runtime-deps` and not `runtime` or `aspnet`?
7. What is in a "chiseled" image, what's missing, and why does that matter for security?
8. Why are the `.csproj` files copied and restored before the source code in the Dockerfile?
9. What happens on `docker stop` if PID 1 ignores `SIGTERM`, and what would that mean for the AOF?
10. The container runs as UID 1654 and you mount `-v /srv/redis:/data`. What can go wrong, and how
    does the server react?

<details><summary>Answers</summary>

1. No JIT at startup: code is precompiled, and unreachable framework code is trimmed, so there's less to
   map and nothing to compile; no IL, metadata or tiering bookkeeping is resident.
2. Reflection.Emit / expression compilation (use source generators or precomputed delegates);
   reflection-based serialization (System.Text.Json source generation); dynamic assembly loading or
   `Type.GetType` by name (static registration, `[DynamicallyAccessedMembers]`).
3. `IsAotCompatible=true` on library projects enables the trim and AOT analyzers on every build, and
   `TreatWarningsAsErrors` makes their warnings fatal.
4. It generates the marshalling code at compile time, so no IL stubs are needed at run time, which is
   AOT-safe, and it's faster.
5. Dynamic PGO can devirtualise and inline hot interface or virtual calls guarded by observed types, and
   use the host's widest SIMD. This server's hot path uses sealed types, structs and spans, so there was
   little to devirtualise.
6. A self-contained native binary doesn't need the .NET runtime, only its native dependencies (libc and
   friends), which is all `runtime-deps` contains.
7. Only the files needed to run (libc, certificates, tzdata, passwd). No shell, package manager or
   coreutils, so a compromised process can't easily pivot, and CVE scanners have far less to report.
8. Layer caching: dependencies change rarely, code often. Restoring from project files alone lets code
   changes reuse the cached restore layer.
9. Docker waits for the grace period (10 s) and then sends SIGKILL: no final fsync and no final save, so up
   to ~1 s of acknowledged writes under `everysec` could be lost, and a save on shutdown never happens.
10. If the host directory isn't writable by UID 1654, snapshot and AOF creation fail. With AOF enabled at
    startup, loading or creating the AOF fails and the server refuses to start; at runtime, failed writes
    turn into `MISCONF` refusals for write commands. Fix: chown the directory, or use a named volume.
</details>
