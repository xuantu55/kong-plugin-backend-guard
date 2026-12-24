-- One Kong node of T9, without Kong: the real sync, lease and redis modules over `pools` cluster-scope pools.
-- usage: resty ... t9.lua <node id> <redis host> <epoch start> <seconds> <result> <pools>
-- result lines: "S pool ok_at" for each good sync seen, "R0/R1 pool n" for the recovery counter at second 5 and at the end.
local pools_mod = require "kong.plugins.backend-guard.pools"
local slots_mod = require "kong.plugins.backend-guard.slots"
local lease = require "kong.plugins.backend-guard.lease"
local sync_mod = require "kong.plugins.backend-guard.sync"
local script = require "kong.plugins.backend-guard.script"
local redis = require "kong.plugins.backend-guard.redis"

local node, host, start, seconds, path, count = arg[1], arg[2], tonumber(arg[3]), tonumber(arg[4]), arg[5], tonumber(arg[6])
local WARM = 5
local d = ngx.shared.guard
local function now() ngx.update_time() return ngx.now() end
local stop = start + seconds
math.randomseed(tonumber(node:match("%d+")) * 7919)

local conf = { mode = "standalone", host = host, port = 6379 }
local configs = {}
for i = 1, count do
  configs[i] = { __plugin_id = string.format("plugin-%04d", i), group = string.format("p%04d", i), limit_scope = "cluster",
                 limit = 100, fallback_limit = 2, redis = conf }
end
local list = pools_mod.build(configs).list

local slots = slots_mod.new(d, node, ngx.worker.pid(), ngx.now)
assert(slots:register())
for _, p in ipairs(list) do
  assert(slots:ensure(p.id, p.redis_hash, p.shard))
  d:safe_set(p.id .. ":dirty", 1)
end
-- Every node must be set up before the start, or the run measures the start-up.
if now() > start then
  io.stderr:write("late: set-up ended ", string.format("%.2f", now() - start), " s after the start\n")
  os.exit(3)
end
ngx.sleep(start - now())

local pending = 0
local function spawn(fn)
  pending = pending + 1
  local ok, err = pcall(ngx.thread.spawn, function() pcall(fn) pending = pending - 1 end)
  if not ok then pending = pending - 1 error(err, 0) end
end
local sync = sync_mod.new({
  dict = d, node_id = node, clock = ngx.now, list = function() return list end, spawn = spawn,
  worker = slots, alive = function() return true end,
  send = function(c, lane, calls) return redis.pipeline_eval(c, script.source, script.sha, calls, lane) end,
})

-- Load that changes: about 50 pools every 0.1 s get new counters, within the lease they hold.
local function churn()
  while now() < stop do
    for _ = 1, 50 do
      local p = list[math.random(#list)]
      local eff = lease.effective(d, p, now())
      local v = math.random(0, eff)
      d:set(p.id .. ":in", v)
      d:set(p.id .. ":peak1", v)
      d:incr(p.id .. ":rej", math.random(0, 5))
      d:safe_set(p.id .. ":dirty", 1)
    end
    ngx.sleep(0.1)
  end
end

local out, seen = {}, {}
local function recovery(tag)
  for i, p in ipairs(list) do out[#out + 1] = string.format("%s %d %d", tag, i, d:get(p.id .. ":recovery") or 0) end
end
local function sample()
  local snapped = false
  while now() < stop do
    for i, p in ipairs(list) do
      local at = d:get(p.id .. ":ok_at")
      if at and at > 0 and at ~= seen[i] then
        seen[i] = at
        out[#out + 1] = string.format("S %d %.3f", i, at)
      end
    end
    if not snapped and now() >= start + WARM then snapped = true recovery("R0") end
    ngx.sleep(0.05)
  end
end

-- sync:run ends after 60 s: take the lock again.
local function guard()
  while now() < stop do
    if sync:try_lock() then
      sync:run(function() return now() >= stop end)
      local give_up = now() + 5
      while pending > 0 and now() < give_up do ngx.sleep(0.05) end
    end
    ngx.sleep(0.1)
  end
end

local threads = { ngx.thread.spawn(churn), ngx.thread.spawn(sample), ngx.thread.spawn(guard) }
for _, t in ipairs(threads) do ngx.thread.wait(t) end
recovery("R1")
local f = assert(io.open(path, "w"))
f:write(table.concat(out, "\n"), "\n")
f:close()
