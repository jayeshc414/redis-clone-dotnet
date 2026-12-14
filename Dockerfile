# syntax=docker/dockerfile:1
# Native AOT build: the SDK "-aot" image carries clang/lld for the native link step.
FROM mcr.microsoft.com/dotnet/sdk:10.0-noble-aot AS build
WORKDIR /src
# Restore first, from project files only, so the layer is cached until dependencies change.
COPY global.json Directory.Build.props Directory.Packages.props ./
COPY src/RedisClone.Core/RedisClone.Core.csproj src/RedisClone.Core/
COPY src/RedisClone.Server/RedisClone.Server.csproj src/RedisClone.Server/
# Optional: behind a TLS-intercepting proxy, pass its CA bundle with
#   docker build --secret id=extra_ca,src=/path/to/ca.pem ...
# It is used for the restore only and never stored in an image layer.
RUN --mount=type=secret,id=extra_ca,required=false \
    if [ -f /run/secrets/extra_ca ]; then export SSL_CERT_FILE=/run/secrets/extra_ca; fi; \
    dotnet restore src/RedisClone.Server -r linux-x64
COPY src/ src/
RUN dotnet publish src/RedisClone.Server -c Release -r linux-x64 --no-restore -o /app \
    && rm -f /app/*.dbg /app/*.pdb \
    && mkdir /data

# Runtime: Ubuntu "chiseled" runtime-deps (glibc and friends, no shell, no package manager, non-root).
FROM mcr.microsoft.com/dotnet/runtime-deps:10.0-noble-chiseled
COPY --from=build /app/redis-clone /usr/local/bin/redis-clone
# 1654 is the chiseled image's non-root "app" user; /data must be writable for snapshots and the AOF.
COPY --from=build --chown=1654:1654 /data /data
WORKDIR /data
USER 1654
EXPOSE 6379
VOLUME ["/data"]
ENTRYPOINT ["/usr/local/bin/redis-clone", "--dir", "/data", "--bind", "0.0.0.0"]
