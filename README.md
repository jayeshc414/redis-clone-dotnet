# redis-clone-dotnet

A Redis-compatible key-value server written in modern .NET (10, LTS), built as a deep dive into
memory, async I/O and performance. See [docs/PLAN.md](docs/PLAN.md) for the milestone plan.

## Run it in Docker

```bash
docker build -t redis-clone .
docker run -d -p 6379:6379 -v redis-clone-data:/data redis-clone --appendonly yes
redis-cli ping
```

The image is ~26 MB: a 3.6 MB Native AOT binary on Ubuntu chiseled `runtime-deps` (non-root, no shell).
