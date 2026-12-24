-- Background loop that reports pools to Redis in batches. One instance holds the
-- timer lock; each (Redis, shard) has at most one batch in flight.
-- The timer lock alone cannot promise that: a worker that stands still loses it with batches in
-- flight. So every worker has a note for each (Redis, shard) in the dict (slots.lua) that it alone
-- writes: set from before the send until the batch is done. It has no time limit; the others stop
-- caring only when that worker is dead.
local lease = require "kong.plugins.backend-guard.lease"

local INTERVAL = 0.5    -- s between reports of a clean pool
local DIRTY_GAP = 0.1   -- s between reports of a dirty pool
local EPS = 1e-9
local BATCH = 64
local LANES = 4
local LOCK_TTL = 1
local RUN_FOR = 60      -- s, then the loop ends to free memory
local STEP = 0.1

local M = {}
M.__index = M

function M.new(o)
  return setmetatable({
    d = o.dict, node_id = o.node_id, clock = o.clock, list = o.list, spawn = o.spawn,
    send = o.send, on_batch = o.on_batch,
    worker = o.worker,  -- slots.lua: this worker in the list of workers
    token = o.worker.token, alive = o.alive,
    busy = {},       -- "<redis_hash>\0<lane>" -> true while a job runs
    flying = {},     -- "<redis_hash>:<shard>" -> true for the batches of this worker in flight
    leaving = false, -- the lock was given up; jobs end after the batch in flight
    bad = {},        -- redis_hash -> { [shard] = true } for shards on the probe lane
    last_probe = {}, -- redis_hash -> shard probed last
  }, M)
end

-- A worker that is not in the list cannot tell the others about its batches.
function M:try_lock()
  if not self.worker.registered then return false end
  return self.d:safe_add("own", self.token, LOCK_TTL) and true or false
end

-- the gap between get and replace is accepted (spec 7)
function M:renew()
  if self.d:get("own") ~= self.token then return false end
  return self.d:replace("own", self.token, LOCK_TTL) and true or false
end

function M:unlock()
  if self.d:get("own") == self.token then self.d:delete("own") end
end

local function due(d, p, now)
  if not d:get(p.id .. ":seq") then return false end  -- pool was dropped
  local sent = d:get(p.id .. ":sent_at")
  if not sent then return true, 0 end
  local dt = now - sent
  if dt >= INTERVAL - EPS or dt < 0 then return true, sent end  -- < 0: the clock stepped back
  return d:get(p.id .. ":dirty") ~= nil and dt >= DIRTY_GAP - EPS, sent
end

-- The pools that waited longest, or busy pools would keep the others out.
local function oldest(b)
  if #b > BATCH then table.sort(b, function(x, y) return x.sent < y.sent end) end
  local pools = {}
  for i = 1, math.min(#b, BATCH) do pools[i] = b[i].pool end
  return pools
end

-- true, or false and the first error
local function send_batch(self, lane, pools)
  local d = self.d
  local calls, used, sent = {}, {}, {}
  local now = self.clock()
  for _, p in ipairs(pools) do
    local r = lease.report(d, p, now)
    if r then
      calls[#calls + 1] = { key = p.key, args = { self.node_id, p.limit, p.fallback_limit, r.held, r.need, r.demand, r.seq } }
      used[#calls], sent[#calls] = p, r
    end
  end
  if #calls == 0 then return true end

  local t0 = self.clock()
  local ok, res, err = pcall(self.send, used[1].redis, lane, calls)
  if ok and self.on_batch then pcall(self.on_batch, self.clock() - t0) end
  if not ok or type(res) ~= "table" then
    for _, p in ipairs(used) do lease.fail(d, p) end
    return false, ok and err or res
  end

  local all_ok, first = true, nil
  for i, p in ipairs(used) do
    local x = res[i]
    if type(x) == "table" and type(x.ok) == "table" then
      lease.apply(d, p, x.ok, self.clock(), sent[i])
    else
      lease.fail(d, p)
      all_ok, first = false, first or (type(x) == "table" and x.err) or "bad reply"
    end
  end
  return all_ok, first
end

local function shard_key(h, shard) return h .. ":" .. shard end

-- Is a batch of this shard in flight, in any worker?
local function in_flight(self, h, shard)
  return self.flying[shard_key(h, shard)] or self.worker:others_send(h, shard, self.alive)
end

local function release(self, h, shard)
  self.flying[shard_key(h, shard)] = nil
  self.worker:end_batch(h, shard)
end

-- Takes the shard for one batch. False: another batch of it is in flight, or may be.
-- Write first, then look at what others wrote: of two workers at least one sees the other.
local function take(self, h, shard)
  local k = shard_key(h, shard)
  if self.flying[k] or not self.worker:begin_batch(h, shard) then return false end
  self.flying[k] = true
  if self.worker:others_send(h, shard, self.alive) then
    release(self, h, shard)
    return false
  end
  return true
end

local function job(self, h, lane, work)
  for _, w in ipairs(work) do
    if self.leaving then break end
    if take(self, h, w.shard) then
      local ok, good, err = pcall(send_batch, self, lane, w.pools)
      release(self, h, w.shard)
      if not ok then good, err = false, good end
      local bad = self.bad[h]
      if good then
        if bad then bad[w.shard] = nil end
      else
        if not bad then bad = {}; self.bad[h] = bad end
        if not bad[w.shard] then
          ngx.log(ngx.ERR, "backend-guard sync: shard ", w.shard, " failed, trying again: ", tostring(err))
        end
        bad[w.shard] = true
      end
    end
  end
end

local function launch(self, h, lane, work)
  local bkey = h .. "\0" .. lane
  if self.busy[bkey] then return end
  self.busy[bkey] = true
  local ok = pcall(self.spawn, function()
    local jok, err = pcall(job, self, h, lane, work)
    if not jok then ngx.log(ngx.ERR, "backend-guard sync: ", tostring(err)) end
    self.busy[bkey] = nil
  end)
  if not ok then self.busy[bkey] = nil end
end

-- next shard after the one probed last, wrapping around
local function pick(batches, last)
  local after, first
  for s in pairs(batches) do
    if not first or s < first then first = s end
    if s > (last or -1) and (not after or s < after) then after = s end
  end
  return after or first
end

function M:tick()
  local d, now = self.d, self.clock()
  local by_hash, held = {}, {}
  local function is_held(h, shard)
    local k = shard_key(h, shard)
    if held[k] == nil then held[k] = in_flight(self, h, shard) end
    return held[k]
  end
  for _, p in ipairs(self.list()) do
    local is_due, sent
    if p.scope ~= "node" and p.redis_hash then is_due, sent = due(d, p, now) end
    if is_due and is_held(p.redis_hash, p.shard) then is_due = false end
    if is_due then
      local h = p.redis_hash
      local g = by_hash[h]
      if not g then g = { good = {}, bad = {} }; by_hash[h] = g end
      local bad = self.bad[h]
      local set = (bad and bad[p.shard]) and g.bad or g.good
      local b = set[p.shard]
      if not b then b = {}; set[p.shard] = b end
      b[#b + 1] = { pool = p, sent = sent }
    end
  end

  for h, g in pairs(by_hash) do
    local lanes = {}
    for shard, pools in pairs(g.good) do
      local lane = shard % LANES + 1
      local w = lanes[lane]
      if not w then w = {}; lanes[lane] = w end
      w[#w + 1] = { shard = shard, pools = oldest(pools) }
    end
    for lane, work in pairs(lanes) do launch(self, h, lane, work) end

    if not self.busy[h .. "\0probe"] then
      local s = pick(g.bad, self.last_probe[h])
      if s then
        self.last_probe[h] = s
        launch(self, h, "probe", { { shard = s, pools = oldest(g.bad[s]) } })
      end
    end
  end
end

-- When this returns, batches may still be in flight: the caller waits for their jobs. The next owner
-- leaves their shards alone and serves the others.
function M:run(exiting, each)
  self.leaving = false
  local t0 = self.clock()
  while self:renew() do
    if exiting() or self.clock() - t0 >= RUN_FOR then break end
    local ok, err = pcall(self.tick, self)
    if not ok then ngx.log(ngx.ERR, "backend-guard sync: tick: ", tostring(err)) end
    if each then
      ok, err = pcall(each)
      if not ok then ngx.log(ngx.ERR, "backend-guard sync: each: ", tostring(err)) end
    end
    ngx.sleep(STEP)
  end
  self.leaving = true  -- jobs end after the batch in flight
  self:unlock()
end

return M
