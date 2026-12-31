# backend-guard

Kong plugin that keeps concurrent requests Kong sends to a backend near a configured `limit`, on one node or across a cluster. Tested with Kong OSS **3.9.1** and **3.9.5**; the load tests ran on 3.9.1. Prefer 3.9.5: 3.9.2 to 3.9.5 fix security problems of Kong and its nginx. Cluster scope needs **Redis ≥ 6.2**. Licensed under **Apache-2.0**.

## What it does / what it does not do

- Counts in-flight proxy requests per **pool** (one plugin instance, or many instances sharing a `group`).
- In **node** scope, each Kong node enforces its own cap. In **cluster** scope, nodes coordinate through Redis; a background sync runs on timers, **not** on the request path.
- A request **never waits on Redis**. At most it may wait locally up to `hold_timeout` for a free slot.
- This is **not** a per-user queue, **not** fair queuing, and **not** ordered delivery. Over limit, new requests get **429** (or pass through when `enforce: false`).
- It limits what Kong sends. The backend can still be busier than Kong counts; see [below](#why-the-backend-can-see-more-than-kong-counts).

## Install

1. Add the plugin to Kong (3.5 or later). Run `luarocks install kong-plugin-backend-guard`, or `luarocks make kong-plugin-backend-guard-0.1.4-1.rockspec` from a checkout of this repository. Both download `kong-redis-cluster`, which needs `curl` or `wget`; use LuaRocks 3.12 or later. If you copy the files instead, copy `kong/plugins/backend-guard/`; it holds all the Lua code of the plugin.
2. Enable it:

   ```bash
   export KONG_PLUGINS=bundled,backend-guard
   export KONG_NGINX_HTTP_LUA_SHARED_DICT="kong_backend_guard 10m"
   ```

   If `KONG_NGINX_HTTP_LUA_SHARED_DICT` already has entries, append:

   ```text
   a 50m; lua_shared_dict kong_backend_guard 10m
   ```

3. **Redis Cluster mode** needs the Lua library **kong-redis-cluster**, version **1.8.0**. Standalone and Sentinel mode need no extra library. Without it Kong still starts, but nodes cannot share the limit: each one uses `fallback_limit`, or its last lease if it had synced before and that is higher, up to `limit`. For the first 3 s after its last sync a node keeps that lease, also when it is lower than `fallback_limit`. The log then has an error that names the missing library, for each pool every 10 minutes, and `kong_backend_guard_sync_age_seconds` keeps growing. Set an alert on that metric.

**Shared dict size:** about `pools × (30 + 8 × worker_processes) + (1 + 16 × Redis servers) × worker_processes` keys at ~150 bytes each. Example: 500 pools × 16 workers → ~12 MB; use at least **16m**. A pool that left the config gives its keys back after 60 s, except three small ones (about 450 bytes) that stay until Kong restarts; a reload keeps them.

## Examples

Node scope (no Redis):

```yaml
_format_version: "3.0"
services:
  - name: example
    url: http://backend:8080
    retries: 0
    routes:
      - name: example
        paths:
          - /example
        plugins:
          - name: backend-guard
            config:
              limit: 50
              limit_scope: node
              enforce: false
```

Cluster scope (standalone Redis, short hold, no upstream retries):

```yaml
_format_version: "3.0"
services:
  - name: example
    url: http://backend:8080
    retries: 0
    routes:
      - name: example
        paths:
          - /example
        plugins:
          - name: backend-guard
            config:
              limit: 100
              limit_scope: cluster
              hold_timeout: 1
              group: example-api
              redis:
                mode: standalone
                host: redis.internal
                port: 6379
```

## Rollout

1. Set **`enforce: false`** first. Traffic still reaches the backend; the plugin increments `would_reject_total` when it would have rejected.
2. Watch **`kong_backend_guard_would_reject_total`**. It is often **higher than real rejections** when `hold_timeout` > 0, because dry-run does not wait for a slot.
3. Set **`enforce: true`**. Requests already admitted keep their slots until they finish.
4. A request that was already running over the limit when you switch to `true` is not cut. The limit holds once those requests end.
5. In cluster scope, a pool that is new in Redis, or whose data was lost, starts with a **2 s recovery window**. In that window a node can hold at most `fallback_limit` new slots, so a busy route may see a short burst of 429.

## Configuration

| Field | Type | Default | Rules |
|-------|------|---------|--------|
| `limit` | integer | (required) | > 0. Max concurrent slots for the pool. |
| `limit_scope` | string | (required) | `node` or `cluster`. |
| `hold_timeout` | number | none | 0–5 seconds. **Required** when `limit_scope` is `cluster`. On **node** scope, omitted means **0** (no wait). |
| `hold_max` | integer | 4 × `limit` | > 0. Max concurrent waiters **per Kong node**; omitted means **4 × `limit`**. |
| `fallback_limit` | integer | `1` | 0 … `limit`. Per-node floor when Redis is stale or missing. Must not exceed `limit`. |
| `group` | string | none | 1–64 chars: `[\w_.-]+`. Instances with the same `group` (and matching scope/Redis identity) share one pool. |
| `retry_after` | integer | `1` | 1–3600. Base seconds for `Retry-After` and response body. |
| `enforce` | boolean | `true` | `false`: count would-be rejects, allow traffic. `true`: reject when full. |
| `redis` | object | none | **Required** for `cluster`; **must not** be set for `node`. |
| `redis.mode` | string | (required) | `standalone`, `sentinel` or `cluster`. |
| `redis.host` | string | none | Required for `standalone`; only for that mode. |
| `redis.port` | integer | `6379` | Standalone port. |
| `redis.database` | integer | `0` | DB index for `standalone` and `sentinel`. Must not be set for `cluster` mode. |
| `redis.cluster_nodes` | array | none | Required for `cluster`: `{ host, port }` entries. (Same name as in Kong's rate-limiting-advanced, but its entries use `ip` instead of `host`.) |
| `redis.sentinel_master` | string | none | Required for `sentinel`: the master name that Sentinel monitors. |
| `redis.sentinel_nodes` | array | none | Required for `sentinel`: `{ host, port }` entries; `port` defaults to `26379`. List all sentinels. |
| `redis.sentinel_username` | string | none | ACL user on the sentinels; encrypted, referenceable. |
| `redis.sentinel_password` | string | none | Password of the sentinels; encrypted, referenceable. `redis.password` is **not** used for them. |
| `redis.username` | string | none | ACL user; encrypted, referenceable. |
| `redis.password` | string | none | Encrypted, referenceable. |
| `redis.ssl` | boolean | `false` | TLS to Redis. In `sentinel` mode for the sentinels and Redis alike, with the same `ssl_verify` and `server_name`. |
| `redis.ssl_verify` | boolean | `true` | Verify server certificate. |
| `redis.server_name` | string | none | TLS SNI. |
| `redis.timeout` | integer | `500` | Connect/send/read timeout (ms), 50–1000. The DNS lookup of the host name comes before that and has the timeouts of Kong's DNS client. |
| `redis.key_prefix` | string | `backend-guard` | Key prefix; use **different** prefixes if two Kong fleets share one Redis. |

Not on consumers. **Protocols:** `http`, `https` only.

## Choosing `hold_timeout`

Short local wait for a slot (seconds). `0` rejects immediately when full. Cluster scope must set this field explicitly.

A longer wait lets a slot move to the node that needs it; it also keeps the client waiting longer before a 429. Start with `1` for cluster scope and keep `limit` at **4 × the number of Kong nodes** or more.

**Below `1` in cluster scope**, a 429 can come while there is a free slot in the cluster: the slot reaches the node only after the client was refused. The node therefore keeps asking Redis for one slot more than it uses, until 2 × `retry_after` + 1 s after its last 429, so that a client that waits as long as `Retry-After` says finds the slot. Clients that compete for the last free slots may need a few more tries. Each node keeps at most one such slot, and once a request got in there, nodes that need the slot go first. It stays unused if the client never comes back, so keep `retry_after` short, or set `hold_timeout: 1`, where a waiting request gets the slot itself.

This helps only a client that returns to **the Kong node that refused it**. Behind a load balancer that spreads the requests, the next try can reach a node without a free slot and be refused again. Use `hold_timeout: 1` there. **Simulated, not measured** (a model with one client, `hold_timeout: 0`, `retry_after: 1`, long requests in the other slots, each try on a random node, 300 runs per row):

| Kong nodes | Slots in use | In at the second try | In within 10 tries | Still refused after 40 s |
| --- | --- | --- | --- | --- |
| 2 | 7 of 8 | 44% | 100% | 0% |
| 3 | 9 of 10 | 32% | 97% | 0% |
| 12 | 36 of 37 | 8% | 59% | 15% |
| 12 | 36 of 42 | 8% | 61% | 13% |

In the same model the client is in at the second try in every run when it returns to the same node, and at the first try in every run with `hold_timeout: 1`.

**Measured** cost of keeping one slot for a refused client, against 0.1.2, which did not: 4 Kong nodes, `limit: 50`, `hold_timeout: 0`, 300 requests/s of 200 ms each (more than `limit` allows), clients that never retry, 24 runs per version. 29.30% of the requests were rejected instead of 28.75%, and all 50 slots were in use at some moment in 93.2% of the 5 s windows instead of 99.0%. In-flight requests never went over `limit`.

**Measured** on a test rig: 12 Kong nodes, `hold_timeout: 1`, default `hold_max`, load at about 70% of `limit`, 3 runs of 40 s per cell. Each cell is the share of requests rejected (lowest to highest run). *Even* spreads the load equally; *skewed* sends one node 6 times the load of the others. In-flight requests never went over `limit`.

| `limit` | Request time | Even | Skewed |
| --- | --- | --- | --- |
| 200 | 20 ms | 0% | 0–0.2% |
| 200 | 200 ms | 0% | 0–0.1% |
| 200 | 2 s | 0% | 0% |
| 50 | 20 ms | 0% | 0.1–0.3% |
| 50 | 200 ms | 0% | 0.1% |
| 50 | 2 s | 0–0.1% | 0–0.1% |
| 10 | 20 ms | 15.5–16.0% | 29.0–34.2% |
| 10 | 200 ms | 5.0–6.2% | 8.8–10.2% |
| 10 | 2 s | 3.6–6.4% | 3.8–7.6% |
| 3 | 20 ms | 63.3–65.4% | 45.2–70.9% |
| 3 | 200 ms | 27.9–32.7% | 24.0–30.9% |
| 3 | 2 s | 3.6–21.7% | 9.7–30.4% |

A single exact counter fed the same requests rejects nothing in the `limit` 50 and 200 rows. It rejects up to 1.2% for `limit` 3 with 200 ms requests, up to 3% for `limit` 10 with 2 s requests, and up to 18% for `limit` 3 with 2 s requests. With `limit` 3 and 2 s requests a run has few requests, so its real load was anywhere from 47% to 93%.

**Simulated, not measured** (a model with evenly spread random arrivals and no client retries), to show the effect of `hold_timeout` itself:

| `hold_timeout` | `limit` 50 or more | `limit` 10, 12 nodes |
| --- | --- | --- |
| `0` | – | 40–42% rejected, already at 30% load |
| `0.5` | up to 2.2% | 9–29% |
| `1` | up to 0.5% | 2.5–15% |
| `2` | – | 0.2–7% |

### Choosing `hold_max`

`hold_max` caps how many requests may wait on one node at once; the next one gets a 429 immediately. Short requests with a skewed load fill it first. In a separate run, with an earlier version, of the `limit` 50, 20 ms, skewed case, `50` rejected 1.5–2.7%, `200` (the default, 4 × `limit`) rejected 0.4–0.5% and `1000` rejected 0.1–1.1%. Every waiting request holds a client connection on that node, for at most `hold_timeout`: 12 nodes with `limit` 50 may hold 2400 waiting connections in total. Set a lower `hold_max` if that is too many.

## `limit` vs node count

Avoid **cluster** scope when `limit` is smaller than the number of Kong nodes you run. Kong logs a warning when `limit` < **4 ×** live nodes reported for the pool.

**Leave headroom when the load is skewed.** The nodes share out the slots, so a few are always free on a quiet node, or on their way from one node to another, while the busiest node has none left and rejects. This costs about **1–2 slots per Kong node**, whatever the `limit`, so a small `limit` feels it sooner. It never lets more than `limit` through. A node that has no slots to spare reports every 0.1 s instead of every 0.5 s, so that free slots move on quickly.

Measured with 12 nodes and 20 ms requests, where a single exact counter rejects nothing (3 runs per cell, real load in brackets):

| `limit` | Load | Rejected |
| --- | --- | --- |
| 200 | skewed | 0.2–0.3% (78%), 3–7% (91–94%), 7–9% (96–97%) |
| 200 | even | 0.1–0.2% (96%) |
| 50 | skewed | 0.2–0.4% (74%), 2–3% (78%), 6–7% (82%), 12–14% (87%) |

**Redis load grows with pools × Kong nodes.** Each node reports each cluster pool about twice per second when it is quiet and up to 10 times per second when it is busy; one report is one short script. Measured with 12 nodes, all pools busy and one Redis core at 99% CPU:

| Busy pools | Reports per second the Redis core managed | Longest wait of a pool for its next report |
| --- | --- | --- |
| 300 | 6,000–8,200 | 1.5 s |
| 300 | 4,900–5,500 (slower server) | 1.9 s |
| 400 | 6,600–6,900 | 1.8 s |
| 500 | 7,900–8,000 | 1.8 s |

So plan for at most about **300 busy pools × 12 nodes per Redis core** (pools × nodes = 3,600) if the core manages at least 6,000 reports per second, and fewer on a slower core. With more, the limit still holds (a node keeps its lease for 5 s after its last report), but slots move more slowly. Watch the CPU of Redis, and use **`redis.mode: cluster`** to spread many pools over several primaries.

## Choosing `fallback_limit`

Start with **`limit ÷ maximum Kong nodes`** (rounded down). It is the number of slots a node may use when it cannot reach Redis. Higher keeps more traffic flowing in an outage; lower keeps the total closer to `limit`.

**Over-limit when Redis or data is unhealthy** (worst-case **N** = configured `limit`; effects **add** if several happen together):

| Situation | Behavior | Max over **N** |
|-----------|----------|----------------|
| Redis healthy | Normal lease | **0** (new grants follow limit) |
| Redis unreachable | Nodes keep their last lease. After **3 s** without a sync, each node may use at least `fallback_limit` | For each node whose lease is below `fallback_limit`: the difference |
| Node just started | **429** until the first answer from Redis: it asks within about **0.5 s**, plus the DNS lookup of the Redis host. With no answer after **3 s**, or after an error, the row below applies. Send it traffic only after that, or set `hold_timeout` | **0** |
| New node while Redis down | Local `fallback_limit` only | **`fallback_limit`** per new node |
| A live node loses Redis for more than **5 s** while other nodes keep it | Redis gives its share to the other nodes | The leases of the cut-off nodes, until they reconnect and the extra requests end |
| Redis loses its data | For **2 s** nodes report what they hold | The share of a node that reports only after those 2 s, plus `fallback_limit` for each new node |
| The network splits and each side has its own Redis primary | Each side shares out the full limit. The extra stays until the network is whole again, also when the old primary stops taking writes, because a node without Redis keeps its last lease | **N**, and for each cut-off node whose lease is below `fallback_limit`: the difference |
| A node dies | Its share is free again after **5 s** | **0** |
| A node shuts down | Same as a dead node. A reload keeps its lease | Requests that still run on that node more than **5 s** after its last sync |
| Nodes have different `limit` values during a rollout | Each node asks with its own value | The difference between the two limits |
| Plugin enabled on a busy route | Up to `fallback_limit` per node for the first **2 s** | **0**, but expect a burst of 429 |
| Missing shared dict or dict full | **503**; `enforce: false` allows pass-through | Not counted |

## Groups

Plugin instances with the same **`group`** (and the same `limit_scope` and Redis identity) share one pool. **`limit`** and **`fallback_limit`** become the **minimum** across those instances. Mismatched values set metric **`config_conflict`** to **1** and log a warning.

With **Kong Ingress Controller**, set an explicit **`group`**. Without it the pool is named after the plugin id, and one KongPlugin attached to several routes or services becomes several plugins, each with its **own pool and its own full `limit`**. An Ingress with several hosts, or a Service with several ports, does this too. Several paths of one host that go to the same service port are one route, so one pool. Tested with KIC 3.5.16 and Kong 3.9.5 without a database: such an id is the same on every Kong pod and stays the same after a config push, a restart of KIC or of a Kong pod, and a new `limit`. It changes, and the pool then starts again, when the Ingress, its host or the service is renamed. From the source of KIC (not tested), it also changes when the service port changes, the rules of an HTTPRoute are reordered, or KIC is upgraded across 3.4.5.

## Responses

Rejected clients get JSON with **`schema_version`** (currently **2**), `source`, `status`, `reason`, and `retry.after_seconds`.

| HTTP | status | reason | Meaning |
|------|--------|--------|---------|
| **429** | `busy` | `capacity` | The request never reached the backend, so it is safe to retry, even a **POST**. |
| **503** | `error` | `guard_unavailable` | The shared dict is missing or full. A Redis outage does not cause this. The request never reached the backend. |

Header **`Retry-After`** is set (ceil of delay). Body `after_seconds` is random in **[`retry_after`, 2 × `retry_after`]**.

## Why the backend can see more than Kong counts

- **The client leaves early.** Kong frees the slot at once, but the backend may still work on the request.
- **Kong times out** while the backend still works.
- **Kong retries** a failed request. Set `retries: 0` on the service.

`proxy_ignore_client_abort on` (an Nginx setting) makes Kong keep the request, and its slot, until the backend answers. The price: it applies to the whole gateway, so every abandoned request on every route runs to the end.

**WebSocket** and **SSE** hold a slot for the whole connection. The **rate-limiting** plugin runs before this one, so a request that gets a 429 here has already used rate-limiting quota.

## Slow clients

**A client that sends its request slowly** holds no slot in the meantime. The plugin takes the slot when Kong has the whole body, because Nginx passes the request on only then. What follows from this:

- A client that will get a 429 sends its whole body first, also with `Expect: 100-continue`.
- `hold_timeout` starts when the body is complete.
- A plugin that runs after this one and reads the body as a stream, with `ngx.req.socket()` or `lua-resty-upload`, gets the error `request body already exists`. Set `request_buffering: false` on such a route. Plugins that use `kong.request.get_body()`, `kong.request.get_raw_body()` or `ngx.req.read_body()` work as before. No plugin bundled with Kong 3.9.5 calls `ngx.req.socket()`.
- On a route with **`request_buffering: false`**, and for **gRPC**, the backend gets the body as it arrives, so the request holds a slot from the start. A slow client then holds one too.

**A client that reads the answer slowly** holds its slot until it has the whole answer, even if the backend finished long ago. Kong cannot give the slot back earlier. A few such clients can use up a small `limit`, by accident or on purpose:

- Expect this where answers are large and clients are on slow networks. Choose `limit` with room for them, and look at `kong_backend_guard_would_reject_total` with `enforce: false` before you enforce.
- The Nginx setting `send_timeout` (60 s by default) drops a client that takes nothing for that long, and so frees its slot. In Kong, set `nginx_proxy_send_timeout`; it applies to the whole gateway. A client that keeps reading a little can stay.
- A proxy or CDN in front of Kong that takes the answer at full speed avoids the problem.

After a request with a body and `Connection: close`, the slot is held until the client closes the connection or Nginx stops waiting for that: by default after 5 s without data (`lingering_timeout`), 30 s in all (`lingering_time`).

## Redis

ACL permissions: **EVAL**, **EVALSHA**, **HSET**, **HGETALL**, **HDEL**, **EXPIRE**, **TIME**, and **SELECT** when `redis.database` is not 0. For **`redis.mode: cluster`**, also **CLUSTER** and **INFO** (used by the cluster client). For **`redis.mode: sentinel`**, also **ROLE**, and on the sentinels **SENTINEL** (`get-master-addr-by-name`).

### Redis Cluster

```yaml
redis:
  mode: cluster
  cluster_nodes:
    - { host: redis-1, port: 6379 }
    - { host: redis-2, port: 6379 }
    - { host: redis-3, port: 6379 }
```

The entries are where the client starts; it learns the other servers of the cluster from them.

### Redis Sentinel

```yaml
redis:
  mode: sentinel
  sentinel_master: mymaster
  sentinel_nodes:
    - { host: sentinel-1, port: 26379 }
    - { host: sentinel-2, port: 26379 }
    - { host: sentinel-3, port: 26379 }
```

The plugin asks the sentinels for the primary, checks with `ROLE` that it is one, and uses only the primary. It asks again after every batch with an error and every 5 s. If no sentinel answers, it stays with the primary it knows.

- The addresses that Sentinel announces must be reachable from Kong.
- While no primary is up, a failover is like any Redis outage: each node keeps its last lease, and after 3 s without a sync may use at least `fallback_limit`.
- A primary that is cut off from the others still takes writes, so for a while Kong nodes may use two primaries, and together go over `limit`: up to 2 × `limit`, plus, for each cut-off node whose lease is below `fallback_limit`, the difference. Keep the sum of `fallback_limit` over all nodes at or below `limit` (see [Choosing `fallback_limit`](#choosing-fallback_limit)), or this extra can be large. With `min-replicas-to-write 1` and `min-replicas-max-lag 2` on every Redis server, an old primary that has no replica left on its side gives out no more slots about 2 to 3 s after the split, so only the share that the cut-off nodes have by then comes on top (at least `fallback_limit` for each of them). They keep it until they reach the new primary. In tests with 200 ms requests the total was back at `limit` within 6 s after the network was whole again. **Use this only with two or more replicas.** With a single one, the new primary has no replica after a failover and takes no writes either, until the old server is back: all nodes then stay on their last lease or `fallback_limit`.

Use distinct **`redis.key_prefix`** values when two Kong clusters share one Redis. Enable **`redis.ssl`** / **`redis.ssl_verify`** as needed.

## Metrics

Enable Kong’s **prometheus** plugin. Names are exported as `kong_backend_guard_*` with label **`pool`**.

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `kong_backend_guard_inflight` | gauge | `pool` | Requests holding a slot |
| `kong_backend_guard_waiting` | gauge | `pool` | Requests in local hold wait |
| `kong_backend_guard_over_inflight` | gauge | `pool` | Admitted with `enforce: false` while over limit |
| `kong_backend_guard_lease` | gauge | `pool` | Cluster scope: slots Redis last gave this node, without `fallback_limit`; 0 before the first sync. Node scope: `limit` |
| `kong_backend_guard_nodes` | gauge | `pool` | Live nodes in Redis for the pool |
| `kong_backend_guard_sync_age_seconds` | gauge | `pool` | Seconds since last good Redis sync |
| `kong_backend_guard_never_synced` | gauge | `pool` | `1` if this node never synced for the pool |
| `kong_backend_guard_config_conflict` | gauge | `pool` | `1` if grouped configs disagree |
| `kong_backend_guard_rejected_total` | counter | `pool` | Enforced rejections |
| `kong_backend_guard_would_reject_total` | counter | `pool` | Would reject (`enforce: false`) |
| `kong_backend_guard_aborted_total` | counter | `pool` | Requests that held a slot when the client left (status 499) |
| `kong_backend_guard_reclaimed_total` | counter | `pool` | Slots reclaimed from dead workers |
| `kong_backend_guard_recovery_windows_total` | counter | `pool` | Redis recovery windows opened |
| `kong_backend_guard_dict_free_bytes` | gauge | — | Free space in `kong_backend_guard` |
| `kong_backend_guard_sync_batch_seconds` | histogram | — | Redis sync batch latency |

## Related work

- **[Doorman](https://github.com/youtube/doorman)** (YouTube, archived) also shares one capacity among clients with leases, and a server that starts without data first learns what the clients hold. Doorman needs its own servers; this plugin uses Redis. A Doorman client that cannot renew its lease goes to a safe capacity; here a node that loses Redis keeps its last lease, or `fallback_limit` if that is more.
- **[APISIX `limit-conn`](https://apisix.apache.org/docs/apisix/plugins/limit-conn/)** also limits requests in flight. With a Redis policy it asks Redis on every request, so all gateways share one count, but each request pays for the round trip. When a gateway dies, its requests stay counted until `key_ttl` (default 3600 s). This plugin never asks Redis on the request path and gets the slots of a dead node back when its lease ends; in exchange the total can go over `limit` when Redis or a node fails, see [the table](#choosing-fallback_limit).

## Known limits

- A client that **reads the answer slowly** holds its slot until the end; see [Slow clients](#slow-clients).
- If a worker is killed with **SIGKILL (-9)**, its slots stay taken until they are reclaimed, 5 to 10 s later.
- If another process **reuses the PID** of a killed worker, Kong tells the two apart by their start time in `/proc`. Where `/proc` cannot be read, the slots stay taken until that process exits.
- If a worker process **stands still for more than 5 s** (for example a stopped process or a paused VM) in the middle of deleting the keys of a pool that left the config 60 s ago, and that same pool **comes back** into the config during that pause, the worker deletes the keys of a live pool when it goes on. Requests of that pool then get 503 until the next config change, and requests that were in flight at that moment are no longer counted, so the pool can go over `limit` until they end.
- Every pool that ever left the config keeps **three small keys (about 450 bytes)** until Kong restarts. After very many removed pools (roughly 25,000 in a 10 MB dict that holds nothing else) the dict is full and new pools get 503. A Redis that is no longer used, also one whose settings changed (host, password and so on), keeps up to 16 such keys for each worker. Pools without a `group` count once per plugin ID, so recreating plugins adds up; watch `kong_backend_guard_dict_free_bytes`.
- **Split-brain Redis** (two primaries) can each grant up to **N**, so the total can reach 2 × N, plus the difference for each cut-off node whose lease is below `fallback_limit`. Kong nodes that were cut off keep the extra until they reach the new primary; see [Redis Sentinel](#redis-sentinel).
- Missing **`kong_backend_guard`** shared dict → **503** (`guard_unavailable`) for guarded routes.
