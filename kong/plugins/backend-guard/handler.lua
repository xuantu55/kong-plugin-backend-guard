local pools_mod = require "kong.plugins.backend-guard.pools"
local slots_mod = require "kong.plugins.backend-guard.slots"
local lease = require "kong.plugins.backend-guard.lease"
local sync_mod = require "kong.plugins.backend-guard.sync"
local script = require "kong.plugins.backend-guard.script"
local metrics_mod = require "kong.plugins.backend-guard.metrics"
local redis = require "kong.plugins.backend-guard.redis"
local response = require "kong.plugins.backend-guard.response"
local proc = require "kong.plugins.backend-guard.proc"
local random = require "resty.random"
local to_hex = require("resty.string").to_hex

local null = ngx.null
local min = math.min

local WARN_TTL = 600     -- s between two identical warnings of one pool
local METRIC_EVERY = 1
local RECLAIM_EVERY = 5
local STALE_AFTER = 3
local JOBS_WAIT = 5      -- s an exiting worker waits for its batches in flight
local HOLD_ENOUGH = 1    -- s of waiting in which a free slot gets here from any node

local Guard = { PRIORITY = 880, VERSION = "0.1.4" }

-- State of this worker.
local W = { bad = {}, at = {} }
local pending = 0        -- sync jobs in flight

local function present(v)
  if v == nil or v == null then return nil end
  return v
end

local function rand_hex(n)
  return to_hex(random.bytes(n) or tostring(math.random()))
end

local function get_prometheus()
  local loaded = kong.configuration.loaded_plugins
  if not (loaded and loaded.prometheus) then return nil end
  local ok, exporter = pcall(require, "kong.plugins.prometheus.exporter")
  if not ok or not exporter.get_prometheus then return nil end
  return exporter.get_prometheus()
end

local function due(name, every, now)
  local at = W.at[name]
  if at and now >= at and now - at < every then return false end
  W.at[name] = now
  return true
end

local function part(name, fn, ...)
  local ok, err = pcall(fn, ...)
  if not ok then ngx.log(ngx.ERR, "backend-guard ", name, ": ", tostring(err)) end
end

local function log_once(level, pool, name, ...)
  if W.dict:safe_add(pool.id .. ":warn_" .. name, 1, WARN_TTL) then
    ngx.log(level, "backend-guard: pool ", pool.label, " ", ...)
  end
end

local function warn_once(...) log_once(ngx.WARN, ...) end

local function warnings(now)
  local d = W.dict
  for _, p in ipairs(W.pools.list) do
    if p.conflict then
      warn_once(p, "conflict", "has conflicting configuration (limit, fallback_limit or group hash)")
    end
    if p.scope ~= "node" then
      local nodes = d:get(p.id .. ":nodes")
      if nodes and p.limit < 4 * nodes then
        warn_once(p, "low", "limit ", p.limit, " is below 4 x ", nodes, " live nodes")
      end
      local at = lease.ok_at(d, p.id) or d:get(p.id .. ":since")
      if at and now - at > STALE_AFTER then
        warn_once(p, "stale", "has not synced with Redis for over ", STALE_AFTER, " s")
      end
      local why = redis.unusable(p.redis)
      if why then
        log_once(ngx.ERR, p, "library", "cannot sync with Redis, so within ", STALE_AFTER,
          " s this node uses fallback_limit, or its last lease if that is higher, up to limit: ", why)
      end
    end
  end
end

local function reclaim()
  local s = W.slots
  local mine = {}
  for _, p in ipairs(W.pools.list) do mine[p.id] = true end
  s:reclaim(proc.alive)
  for _, id in ipairs(s:known()) do
    if not mine[id] then
      s:retire(id)
      s:drop_if_idle(id)
    end
  end
end

local function ensure(p)
  local ok, err = W.slots:ensure(p.id, p.redis_hash, p.shard)
  if not ok then
    if not W.bad[p.id] then
      ngx.log(ngx.ERR, "backend-guard: cannot create keys of pool ", p.label, ": ", tostring(err))
    end
    W.bad[p.id] = true
    return false
  end
  W.bad[p.id] = nil
  if p.scope ~= "node" then W.dict:safe_set(p.id .. ":dirty", 1) end
  return true
end

-- What failed at startup is tried again, by the lock owner too: its loop lasts a minute.
local function retry_setup()
  if not W.registered and W.slots:register() then W.registered = true end
  if not W.metrics_ready and W.metrics:register() then W.metrics_ready = true end
  for _, p in ipairs(W.pools and W.pools.list or {}) do
    if W.bad[p.id] then ensure(p) end
  end
end

-- Runs in the lock owner on every sync step; paces itself.
local function each()
  if not W.pools then return end
  local now = ngx.now()
  if due("metric", METRIC_EVERY, now) then
    part("setup", retry_setup)
    part("metrics", W.metrics.push, W.metrics, W.pools.list, now)
    part("warnings", warnings, now)
  end
  if due("reclaim", RECLAIM_EVERY, now) then
    part("reclaim", reclaim)
  end
end

local function spawn(fn)
  pending = pending + 1
  local ok, err = pcall(ngx.thread.spawn, function()
    pcall(fn)
    pending = pending - 1
  end)
  if not ok then
    pending = pending - 1
    error(err, 0)
  end
end

-- Threads die with their timer; a killed job would leave its lane busy and its shard marked.
local function wait_jobs()
  local give_up = ngx.now() + JOBS_WAIT
  while pending > 0 and not (ngx.worker.exiting() and ngx.now() >= give_up) do
    ngx.sleep(0.05)
  end
end

local function step()
  retry_setup()
  if W.sync:try_lock() then
    local ok, err = pcall(W.sync.run, W.sync, ngx.worker.exiting, each)
    wait_jobs()
    if not ok then error(err, 0) end
  end
end

-- Timers must not overlap: the run above lasts up to a minute.
local function on_timer(premature)
  if premature or W.busy then return end
  W.busy = true
  local ok, err = pcall(step)
  W.busy = false
  if not ok then ngx.log(ngx.ERR, "backend-guard timer: ", tostring(err)) end
end

function Guard:init_worker()
  if require("ngx.process").type() ~= "worker" then return end
  local d = ngx.shared.kong_backend_guard
  if not d then
    ngx.log(ngx.WARN, "backend-guard: shared dict kong_backend_guard is missing; guarded requests get 503")
    return
  end
  W.dict = d
  W.slots = slots_mod.new(d, rand_hex(8), ngx.worker.pid(), ngx.now, proc.started(ngx.worker.pid()))

  local fresh = rand_hex(16)
  d:safe_add("node", fresh)
  W.registered = W.slots:register() and true or false

  W.metrics = metrics_mod.new(d, "backend_guard", get_prometheus)
  W.sync = sync_mod.new({
    dict = d,
    node_id = d:get("node") or fresh,
    worker = W.slots,
    alive = proc.alive,
    clock = ngx.now,
    list = function() return W.pools and W.pools.list or {} end,
    spawn = spawn,
    send = function(conf, lane, calls)
      return redis.pipeline_eval(conf, script.source, script.sha, calls, lane)
    end,
    on_batch = function(seconds) W.metrics:observe_batch(seconds) end,
  })

  local ok, err = ngx.timer.every(0.5, on_timer)
  if not ok then ngx.log(ngx.ERR, "backend-guard: cannot start timer: ", tostring(err)) end
end

function Guard:configure(configs)
  local old = W.pools
  local new = pools_mod.build(configs)
  W.pools = new
  W.confs = {}
  for _, c in ipairs(configs or {}) do W.confs[c.__plugin_id] = c end
  W.bad = {}

  local keep = {}
  for _, p in ipairs(new.list) do
    keep[p.id] = true
    if p.conflict then
      ngx.log(ngx.WARN, "backend-guard: pool ", p.label, " has conflicting configuration")
    end
  end
  if not W.dict then return end

  for _, p in ipairs(new.list) do ensure(p) end
  for _, p in ipairs(old and old.list or {}) do
    if not keep[p.id] then W.slots:retire(p.id) end
  end
end

local function enter(ctx, pool, kind, start)
  ctx.pool, ctx.kind, ctx.start = pool, kind, start
end

-- Counting part of access. Returns "ok", "busy" or "unavailable".
local function admit(conf, pool)
  local d, s, id = W.dict, W.slots, pool.id
  local ctx = kong.ctx.plugin
  local start = ngx.now()

  local function current() return lease.effective(d, pool, ngx.now()) end
  local function try()
    local r, err = s:take(id, current)
    if r == "full" and pool.scope ~= "node" then d:safe_set(id .. ":dirty", 1) end
    return r, err
  end

  local r = try()
  if r == "ok" then
    enter(ctx, pool, "in", start)
    return "ok"
  end
  if not r then return "unavailable" end

  if conf.enforce == false then
    s:over(id)
    enter(ctx, pool, "over", start)
    return "ok"
  end

  local hold = present(conf.hold_timeout) or 0
  if hold > 0 then
    local w = s:wait_enter(id, present(conf.hold_max) or 4 * conf.limit)
    if w == nil then return "unavailable" end
    if w then
      -- log gives the wait back if this coroutine is cancelled
      ctx.pool, ctx.waiting = pool, true
      local deadline = start + hold
      local res = "busy"
      while true do
        local left = deadline - ngx.now()
        if left <= 0 then break end
        ngx.sleep(min(left, 0.01 + math.random() * 0.04))
        -- The config may have changed during the sleep. If the plugin now has another pool, or
        -- none, the client gets a 429 and tries again.
        local latest = W.pools.by_plugin[conf.__plugin_id]
        if not latest or latest.id ~= id then break end
        pool = latest
        r = try()
        if r == "ok" then
          res = "ok"
          break
        end
        if not r then
          res = "unavailable"
          break
        end
      end
      s:wait_leave(id)
      ctx.waiting = nil
      if res == "ok" then
        enter(ctx, pool, "in", ngx.now())
        return "ok"
      end
      ctx.pool = nil
      if res == "unavailable" then return res end
    end
  end

  -- Retry-After is at most 2 x retry_after (response.lua); 1 s more for the way back.
  s:reject(id, hold < HOLD_ENOUGH and ngx.now() + 2 * (present(conf.retry_after) or 1) + 1 or nil)
  return "busy"
end

-- Does nginx keep the request from the backend until it has the whole body? Not with request_buffering
-- off, and never for gRPC, where the client may wait for an answer before it sends the rest.
local function waits_for_body()
  local route = kong.router.get_route()
  return not (route and route.request_buffering == false) and ngx.var.kong_proxy_mode ~= "grpc"
end

-- The pool of this plugin if it can count, else nil.
local function usable_pool(conf)
  local pool = W.dict and W.pools and W.pools.by_plugin[conf.__plugin_id]
  if pool and not W.bad[pool.id] then return pool end
end

function Guard:access(conf)
  local pool = usable_pool(conf)
  if pool and waits_for_body() then
    -- Before the slot, or a client that sends slowly holds one while the backend has nothing to do.
    -- pcall: if OpenResty cannot read the body here, the request takes its slot now.
    pcall(ngx.req.read_body)
    -- That can take minutes. From here on the request follows the config of now.
    conf = W.confs[conf.__plugin_id]
    if not conf then return end  -- the plugin is gone
    pool = usable_pool(conf)
  end

  local res = "unavailable"
  if pool then
    local ok, r = pcall(admit, conf, pool)
    if ok then
      res = r
    else
      ngx.log(ngx.ERR, "backend-guard: access: ", tostring(r))
    end
  end

  if res == "ok" or (res == "unavailable" and conf.enforce == false) then return end
  return response.exit(kong.response, {
    kind = res == "busy" and "busy" or "unavailable",
    retry_after = present(conf.retry_after) or 1,
  })
end

function Guard:log()
  local ctx = kong.ctx.plugin
  local pool = ctx and ctx.pool
  if not pool then return end
  ctx.pool = nil
  if ctx.waiting then
    W.slots:wait_leave(pool.id)
    ctx.waiting = nil
  end
  if ctx.kind then
    W.slots:release(pool.id, ctx.kind, ctx.start, ngx.now(), kong.response.get_status())
    ctx.kind = nil
  end
end

return Guard
