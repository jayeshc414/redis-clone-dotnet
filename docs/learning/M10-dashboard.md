# M10 – A Blazor dashboard over RESP

## What was built

`src/RedisClone.Dashboard` is a Blazor Web App (.NET 10, Interactive Server render mode). It talks
plain RESP2 over TCP, so it works against **any Redis-compatible server**: redis-clone in single or
sharded mode, or real `redis-server` (fields that only redis-clone reports, such as `execution_mode`,
fall back gracefully).

| Screen | What it does | Commands it sends |
|---|---|---|
| Overview | ops/s, clients, memory, key count; 60 s throughput chart; p50/p99/max latency; top commands | `INFO everything`, `PING` ×3 per poll |
| Keys | glob search, table of key/type/TTL, a detail panel that edits strings, lists, hashes, sets and sorted sets; add element, set/remove TTL, delete with confirmation | `SCAN … MATCH … COUNT`, pipelined `TYPE`+`TTL`, `GET/SET KEEPTTL`, `LRANGE/LSET/RPUSH/LREM`, `HGETALL/HSET/HDEL`, `SMEMBERS/SADD/SREM`, `ZRANGE WITHSCORES/ZADD/ZREM`, `EXPIRE/PERSIST/DEL` |
| Console | dark terminal, history with ↑/↓, redis-cli style replies | anything except streaming commands |
| Replication | a card per node with offset and lag; add a replica; promote one | `INFO replication` (on the primary too, when viewing a replica), `REPLICAOF host port`, `REPLICAOF NO ONE` |
| Config | execution mode, AOF on/off, fsync policy, snapshot rule, BGSAVE, BGREWRITEAOF, all settings | `CONFIG GET *`, `CONFIG SET`, `BGSAVE`, `BGREWRITEAOF` |

A server picker in the top bar (with "add host:port") and a refresh control (paused, 1, 2, 5 or 10 s)
apply to every screen. The sidebar's connection box shows the address, role and execution mode.

Pieces:

* `RespClient`: one socket, `PipeReader` for replies, the **server's own `RespReader`** to parse
  them (one protocol implementation for both sides), a `SemaphoreSlim` so concurrent callers can't
  interleave requests, and `PipelineAsync` to send N commands in one write.
* `RedisConnector` (singleton): one shared connection per endpoint for polling and key operations,
  plus private connections on request. A broken connection is dropped and reopened on the next call.
* `DashboardSession` (scoped: one per browser tab/circuit): selected server, refresh interval,
  a `PeriodicTimer` poll loop, 60 s of throughput and latency history, and a `Changed` event every
  screen re-renders on.
* `InfoSnapshot`, `KeyBrowser`, `CommandLine` (redis-cli tokenizer) and `ReplyFormatter`: plain
  classes, unit-tested without a browser.
* Tests (`tests/RedisClone.Dashboard.Tests`, 83 tests, 95% line coverage of the dashboard): unit
  tests, **bUnit** component tests against a fake client that records every command, and integration
  tests that render the same components against **real in-process servers**, including adding a replica
  through the page, waiting for the sync and promoting it. CI also publishes the app, starts it next to
  a real server and fetches the page and its assets.

## Key concepts

### Blazor Server is a stateful, long-lived connection
With Interactive Server rendering, components run **on the server**. The browser holds a SignalR
connection (a "circuit"); events go up, render diffs come down. Consequences:

* A *scoped* service lives as long as the circuit (the browser tab), not one HTTP request. That makes
  `DashboardSession` the natural home for per-tab state like the selected server and chart history.
* Components can open TCP connections to Redis directly: there's no browser-side code and no extra
  API layer, because the "frontend" already runs on the server.
* The first response is **prerendered** HTML, then the circuit connects and the component renders
  again. Polling starts in `OnAfterRender(firstRender)` only when `RendererInfo.IsInteractive`, so
  the prerender pass doesn't start a timer that nobody will ever see.

### Events from other threads: `InvokeAsync(StateHasChanged)`
The poll loop runs on a thread-pool thread. A component may only render on its renderer's
synchronization context, so every handler of `Session.Changed` wraps its work in
`InvokeAsync(...)`. Calling `StateHasChanged` directly from the timer thread throws (or worse,
races).

### One connection, one conversation
RESP has no request ids: the n-th reply belongs to the n-th request. So a connection must never have two
writers interleaving. `RespClient` serialises callers with a semaphore, and **marks itself broken**
after any failure mid-request (a half-read reply leaves the stream out of step forever). The connector
then replaces it. The Console gets a *private* connection because `SELECT`, `MULTI` and `CLIENT
SETNAME` change connection state, which must not leak into the shared polling connection. Commands that
turn a connection into a stream (`SUBSCRIBE`, `MONITOR`, `PSYNC`) are refused.

### SCAN is a cursor walk, not a query
`SCAN cursor MATCH p COUNT n` visits about *n* slots and returns the matches among them, which may be
none. A page of 50 keys can need many calls when the pattern is selective. `KeyBrowser.ScanAsync` loops
until it has a page or the cursor returns to 0 (with a cap on rounds), de-duplicates (SCAN may return a
key twice during a rehash), and pipelines `TYPE`/`TTL` for the page in one round trip. Keys that expire
between SCAN and TYPE come back as `none` and are dropped.

### Editing data structures through their own commands
There's no "update element" for every type, so each edit maps to a command whose semantics fit:
`SET … KEEPTTL` keeps a string's expiry; `LSET` changes a list item by index; a list has no
remove-by-index, so the item is replaced with a unique marker (`LSET`) and the marker removed with
`LREM key 1 marker`, which leaves equal values elsewhere alone; `ZADD` updates a score; `HSET`, `SREM`,
`HDEL` and `ZREM` do what they say.

### Throughput from a counter, latency from the client's side
`instantaneous_ops_per_sec` is a sampled estimate. The chart instead differentiates
`total_commands_processed` between polls: (Δcommands / Δtime) is exact over the interval. The latency
bars time three `PING`s per poll from the dashboard and report nearest-rank p50/p99/max over 60 s.
That's **round-trip latency as a client sees it** (network + queueing + execution), and it works on any
server, unlike per-command server-side histograms.

### A chart that doesn't scale its text
An SVG with a `viewBox` scales everything, text included, so a 640-wide design becomes huge text on a
wide screen and unreadable text on a phone. The throughput chart draws only the line, area and grid in a
stretched SVG (`preserveAspectRatio="none"` with `vector-effect: non-scaling-stroke` to keep 2 px
strokes). Axis labels, the end dot and the hover tooltip are HTML placed in percent. Hover is pure CSS
(one column per sample), so it costs no SignalR round trip.

## What could break in production

* **No authentication on the dashboard.** Anyone who can reach it can run `FLUSHALL` from the console
  or `REPLICAOF` a primary onto a stranger. Bind it to localhost or put it behind an authenticating
  reverse proxy; the Redis password (`Dashboard:Password`) only protects the Redis side.
* **Polling load.** Every tab polls on its own timer: INFO plus three PINGs per second per tab. INFO
  with `commandstats` walks every command, and on real Redis `INFO everything` is not free. A hundred
  open tabs is a hundred polls per second. Raise the interval or share one poller per endpoint.
* **Big keys.** The detail panel loads up to 500 elements, but `HGETALL` and `SMEMBERS` still fetch
  the *whole* hash or set before trimming, which can block a single-threaded server for a 10M-member
  set. `HSCAN`/`SSCAN` paging would fix this.
* **SCAN `COUNT` on huge keyspaces.** A selective pattern over 100M keys walks many slots per page.
  The round cap keeps each page bounded, but "load more" can be slow.
* **Circuit memory.** Each tab holds its session, history and component state on the server. Leaked
  event subscriptions (forgetting to unsubscribe from `Session.Changed` in `Dispose`) keep dead
  circuits' components alive.
* **Address as seen from where?** "Add replica" sends the primary's address *as the dashboard knows
  it*. If the dashboard reaches the primary through `localhost` or a NAT, the replica can't. The form
  has an override for the address the replica should use.
* **Promote is not failover.** `REPLICAOF NO ONE` on a replica doesn't repoint clients or the other
  replicas, and the old primary keeps accepting writes. That's split brain if both are reachable. Real
  failover needs a coordinator (Sentinel, or an operator who fences the old primary).

## Quiz

1. Why is `DashboardSession` registered as *scoped*, and what is a "scope" in Blazor Server?
2. The poll loop raises `Changed` on a thread-pool thread. What must a component do before
   re-rendering, and why?
3. Why does the console use its own connection while the Keys page shares one?
4. After a timeout half-way through reading a reply, why must the connection be discarded rather than
   reused?
5. `SCAN 0 MATCH user:* COUNT 50` returns cursor 1234 and no keys. Is the scan finished? What next?
6. How do you delete the 3rd item of a list that contains duplicates, using only Redis list commands?
7. Why compute ops/s from `total_commands_processed` deltas instead of displaying
   `instantaneous_ops_per_sec`?
8. What does the dashboard's p99 include that a server-side latency histogram would not?
9. Why are the chart's labels HTML rather than SVG `<text>`?

<details><summary>Answers</summary>

1. One instance per circuit, which is one browser tab's live connection. Per-tab state (selected
   server, refresh interval, chart history) belongs there: a singleton would share it between users, and
   transient would lose it between components.
2. Marshal onto the renderer's synchronization context with `InvokeAsync(StateHasChanged)`.
   Components aren't thread-safe; rendering from another thread throws or races with event handlers.
3. Connection state: `SELECT`, `MULTI`/`EXEC`, `CLIENT SETNAME` and `WATCH` apply to a connection.
   On the shared connection a console `SELECT 3` would make every poll and key lookup use db 3, and a
   `MULTI` would queue the poller's `INFO`.
4. RESP replies are matched to requests by order only. The unread remainder of the old reply would be
   parsed as the answer to the next command, and every reply after it would be off by one.
5. No: only cursor 0 means done. An empty batch just means none of the visited slots matched. Call
   again with cursor 1234.
6. `LSET key 2 <unique-marker>` then `LREM key 1 <unique-marker>`. `LREM key 1 value` would remove
   the first *equal* value, which may be a different index.
7. The counter delta is exact over the poll interval and comparable across servers. The instantaneous
   value is a server-side sample over its own short window, so it misses bursts between polls and
   jitters.
8. Network time both ways, the server's accept/read queueing and any time the command waited behind
   other clients' commands. That's what an application actually experiences.
9. The SVG is stretched to fit the card (`preserveAspectRatio="none"`), so `<text>` inside it would
   be distorted and scale with the width. HTML labels stay at their font size at every width.

</details>
