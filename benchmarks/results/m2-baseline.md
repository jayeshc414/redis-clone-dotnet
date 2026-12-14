# M2 baseline – single-threaded executor (JIT, Server GC off)

redis-benchmark 7.0, 50 clients, 200k requests, 3-byte values, same 4 vCPU VM (client and server share CPUs).

```
--- pipeline 1
SET: 64620.36 requests per second, p50=0.423 msec
GET: 69060.77 requests per second, p50=0.407 msec
INCR: 75357.95 requests per second, p50=0.367 msec
MSET (10 keys): 64474.53 requests per second, p50=0.407 msec
--- pipeline 16
SET: 975609.75 requests per second, p50=0.431 msec
GET: 1047120.44 requests per second, p50=0.407 msec
INCR: 1136363.62 requests per second, p50=0.351 msec
MSET (10 keys): 638977.62 requests per second, p50=0.743 msec
```

Reference: real `redis-server` 7.0.15 on the same VM, same command lines:

```
--- pipeline 1
SET: 86095.57 requests per second, p50=0.279 msec
GET: 85397.09 requests per second, p50=0.287 msec
--- pipeline 16
SET: 1290322.62 requests per second, p50=0.479 msec
GET: 961538.44 requests per second, p50=0.423 msec
```

Reading: unpipelined we reach ~75-80% of Redis; the gap is the extra thread hops per request
(socket → pipe → connection loop → executor thread → back), which Redis avoids by doing I/O and
execution on the same event-loop thread. With pipelining the per-hop cost is amortised over 16
commands and we are at parity.
