-- Slot accounting on a shared dict: pool counters plus one book per worker,
-- so the slots of a dead worker can be given back.
-- Write orders are deliberate: a worker dying between two steps may only
-- leak slots (count too high), never over-grant.
local M = {}
M.__index = M

local BOOKS = { "in", "wait", "over" }
-- Created by ensure. Later writes keep the type and size, so they work in a full dict.
-- ok_at 0: never synced. retired 0: in use. going 0: not being removed.
-- back: until when a refused client may come back (lease.lua). 0: nobody is expected.
-- seq is the last one: without it there is no report, so a pool that is only half there never syncs.
local COUNTERS = { "in", "wait", "over", "base", "rej", "rejected", "would_reject",
                   "aborted", "reclaimed", "recovery", "busy_ms", "busy_n", "back", "lease", "ok_at", "seq" }
-- What a removal deletes; "since" goes last. "going" and "retired" stay for good, like the entry in
-- the list, so no worker can meet a pool of which one of the three is missing or just being deleted.
-- <pool>:came<i>: what "rejected" was when that worker last let a request in. If one of them
-- is still equal to "rejected", a request got in after the last refusal (lease.lua).
-- <pool>:peak<i>: the highest count that the worker at place i of the list saw. One writer per key:
-- two workers that share a key could overwrite the higher value with the lower one.
local ALL = { "seq", "in", "wait", "over", "base", "rej", "busy_ms", "busy_n", "back", "lease", "demand",
              "ok_at", "failed", "dirty", "sent_at", "svc", "nodes", "rejected",
              "would_reject", "aborted", "reclaimed", "recovery" }
local RETIRED_FOR = 60  -- s out of the config before the keys are removed
local GOING_FOR = 5     -- s after which a removal is dead: its worker was killed in the middle

-- "token|pid|start"; an earlier version wrote no start.
local function parse(entry) return entry:match("^(.-)|(%d+)|?(%d*)$") end

-- What a worker writes into its notes: a number, so that it fits in the place of a 0.
local function mark(entry) return ngx.crc32_long(entry) + 1 end

-- start: start time of this process, if known (proc.lua). It tells this worker from a later process
-- with the same pid.
function M.new(dict, token, pid, clock, start)
  local entry = token .. "|" .. pid .. "|" .. (start or "")
  return setmetatable({ d = dict, token = token, pid = pid, clock = clock, listed = {}, notes = {},
                        entry = entry, mark = mark(entry) }, M)
end

local function create(d, key, v)
  local ok, err = d:safe_add(key, v)
  if ok or err == "exists" then return true end
  return nil, err
end

local function book(self, id, name) return id .. ":" .. self.token .. ":" .. name end

-- Two lists live in the dict: "wk" has the workers ("token|pid|start"), "pl" the ids of all pools
-- that ever were. An entry is one key, <list>:<i>, made by one atomic safe_add. A dead worker's is
-- removed by one delete and its place used again; a pool stays in its list for good.
-- <list>:n: how far a reader has to look.
-- Returns the place of the entry.
local function claim(self, list, entry)
  local d, top = self.d, list .. ":n"
  local ok, err = create(d, top, 0)
  if not ok then return nil, err end
  while true do
    local n, free = d:get(top) or 0, nil
    for i = 1, n do
      local e = d:get(list .. ":" .. i)
      if e == entry then return i end
      if not e then free = free or i end
    end
    if not free then
      free = n + 1
      d:incr(top, 1)  -- before the entry exists, so no reader stops short of it
    end
    ok, err = d:safe_add(list .. ":" .. free, entry)
    if ok then return free end
    if err ~= "exists" then return nil, err end  -- else another worker was faster: look again
  end
end

-- fn(entry, place)
local function each(self, list, fn)
  local d = self.d
  for i = 1, d:get(list .. ":n") or 0 do
    local e = d:get(list .. ":" .. i)
    if e then fn(e, i) end
  end
end

-- Ids of all pools that have keys, also those that left the config before this worker started.
-- :since is the first of these keys to be made and the last to be deleted.
function M:known()
  local ids = {}
  each(self, "pl", function(id)
    if self.d:get(id .. ":since") then ids[#ids + 1] = id end
  end)
  return ids
end

-- Is the worker of this entry still there? alive(pid, start) tells about any other process.
function M:lives(entry, alive)
  local token, pid, start = parse(entry)
  if token == self.token then return true end
  pid = tonumber(pid)
  return pid ~= self.pid and alive(pid, start)  -- our pid with another token: it had this pid before us
end

function M:register()
  if self.registered then return true end
  local d = self.d
  local i, err = claim(self, "wk", self.entry)
  if not i then return nil, err end
  self.registered, self.place = true, i
  return true
end

-- out:<place>:<redis_hash>:<shard>: the mark of the worker at that place while it has a batch in
-- flight (sync.lua), else 0. Only that worker writes it. Made before the pool is used, so a write
-- needs no memory. Stays for good: another pool may use it. A killed worker leaves its mark behind;
-- the next worker at that place has another one, so the note then counts for nobody.
local function note(place, h, shard) return "out:" .. place .. ":" .. h .. ":" .. shard end
local function add_note(self, h, shard)
  local k = note(self.place, h, shard)
  if self.notes[k] then return true end
  local ok, err = create(self.d, k, 0)
  if not ok then return nil, err end
  self.notes[k] = true
  return true
end
function M:begin_batch(h, shard) return self.d:replace(note(self.place, h, shard), self.mark) end
function M:end_batch(h, shard) self.d:replace(note(self.place, h, shard), 0) end
function M:others_send(h, shard, alive)
  local found = false
  each(self, "wk", function(entry, i)
    if i ~= self.place and self.d:get(note(i, h, shard)) == mark(entry) and self:lives(entry, alive) then found = true end
  end)
  return found
end

-- The list comes before every key of the pool, so nothing can be left behind unseen. A worker
-- outside its list gets no pool: every slot can be reclaimed.
-- h, shard: where the pool is in Redis, if it syncs.
function M:ensure(id, h, shard)
  local d = self.d
  local ok, err = self:register()
  if ok and h then ok, err = add_note(self, h, shard) end
  if ok and not self.listed[id] then
    ok, err = claim(self, "pl", id)
    self.listed[id] = ok and true
  end
  if ok then ok, err = create(d, id .. ":going", 0) end
  if ok then ok, err = create(d, id .. ":retired", 0) end
  if not ok then return nil, err end
  -- in this order: either drop_if_idle sees that the pool is in use, or we see :going
  d:replace(id .. ":retired", 0)
  local going = d:get(id .. ":going")
  if going ~= 0 then
    if math.abs(self.clock() - going) < GOING_FOR then return nil, "the pool is being removed" end
    d:replace(id .. ":going", 0)
  end

  -- From here on no removal can start.
  ok, err = create(d, id .. ":since", self.clock())
  if not ok then return nil, err end
  for _, name in ipairs(COUNTERS) do
    ok, err = create(d, id .. ":" .. name, 0)
    if not ok then return nil, err end
  end
  for _, name in ipairs(BOOKS) do
    ok, err = create(d, book(self, id, name), 0)
    if not ok then return nil, err end
  end
  ok, err = create(d, id .. ":came" .. self.place, 0)
  if not ok then return nil, err end
  return create(d, id .. ":peak" .. self.place, 0)
end

-- Take a slot: counter first, then book. lease: a number or a function that returns it.
-- The function runs after the counter went up: a report to Redis then either counts this
-- request, or was made with the lease that the function reads.
function M:take(id, lease)
  local d = self.d
  local v, err = d:incr(id .. ":in", 1)
  if not v then return nil, err end
  if type(lease) == "function" then lease = lease() end
  if v > lease then
    d:incr(id .. ":in", -1)
    return "full"
  end
  local ok
  ok, err = d:incr(book(self, id, "in"), 1)
  if not ok then
    d:incr(id .. ":in", -1)
    return nil, err
  end
  local pkey = id .. ":peak" .. self.place
  local peak = d:get(pkey)
  if peak and v > peak then d:replace(pkey, v) end
  local ckey = id .. ":came" .. self.place
  local refused = d:get(id .. ":rejected")
  if refused and refused ~= d:get(ckey) then d:replace(ckey, refused) end
  return "ok"
end

-- Counter first, then book (same order as take).
local function enter(self, id, name)
  local d = self.d
  local v, err = d:incr(id .. ":" .. name, 1)
  if not v then return nil, err end
  local ok
  ok, err = d:incr(book(self, id, name), 1)
  if not ok then
    d:incr(id .. ":" .. name, -1)
    return nil, err
  end
  return v
end

-- Book first, then counter. If the book step fails the counter is left high (leak only).
local function leave(self, id, name)
  local d = self.d
  if d:incr(book(self, id, name), -1) then d:incr(id .. ":" .. name, -1) end
end

function M:over(id)
  if not enter(self, id, "over") then return end
  self.d:incr(id .. ":rej", 1)
  self.d:incr(id .. ":would_reject", 1)
end

-- back: the time by which the client has asked again, if a slot should be kept for it until then.
function M:reject(id, back)
  if back and back > (self.d:get(id .. ":back") or 0) then self.d:replace(id .. ":back", back) end
  self.d:incr(id .. ":rej", 1)
  self.d:incr(id .. ":rejected", 1)
end

function M:release(id, kind, start, stop, status)
  local d = self.d
  leave(self, id, kind)
  d:incr(id .. ":busy_ms", math.max(0, math.floor((stop - start) * 1000 + 0.5)))
  d:incr(id .. ":busy_n", 1)
  if status == 499 then d:incr(id .. ":aborted", 1) end
end

function M:wait_enter(id, hold_max)
  local d = self.d
  local v, err = d:incr(id .. ":wait", 1)
  if not v then return nil, err end
  if v > hold_max then
    d:incr(id .. ":wait", -1)
    return false
  end
  local ok
  ok, err = d:incr(book(self, id, "wait"), 1)
  if not ok then
    d:incr(id .. ":wait", -1)
    return nil, err
  end
  return true
end

function M:wait_leave(id) leave(self, id, "wait") end

-- Give back the books of dead workers. Returns inflight slots reclaimed.
function M:reclaim(alive)
  local d, freed = self.d, 0
  each(self, "wk", function(entry, i)
    if self:lives(entry, alive) then return end
    local token = parse(entry)
    -- the pools are read after the worker is known to be dead: it cannot add one any more
    for _, id in ipairs(self:known()) do
      for _, name in ipairs(BOOKS) do
        local k = id .. ":" .. token .. ":" .. name
        local v = d:get(k)
        if v and v > 0 then
          -- zero the book before touching the counter
          d:replace(k, 0)
          d:incr(id .. ":" .. name, -v)
          if name == "in" then
            freed = freed + v
            d:incr(id .. ":reclaimed", v)
          end
        end
        d:delete(k)
      end
    end
    d:delete("wk:" .. i)
  end)
  return freed
end

function M:retire(id)
  local key = id .. ":retired"
  self.listed[id] = nil
  if self.d:get(key) == 0 then self.d:replace(key, self.clock()) end
end

local function expired(self, id)
  local at = self.d:get(id .. ":retired")
  return at and at ~= 0 and self.clock() - at >= RETIRED_FOR
end

-- Deletes the keys of a pool that is out of use. True when it has none any more.
-- Only the timer lock owner may call this. It does not yield, so two calls never overlap
-- unless a worker is frozen in here for longer than the lock lives. Needs no memory: it works in a
-- full dict. A removal killed in the middle leaves :since, so the next owner finishes it.
function M:drop_if_idle(id)
  local d = self.d
  if not d:get(id .. ":since") then return true end
  if not expired(self, id) then return false end
  local going = id .. ":going"
  if not d:replace(going, self.clock()) then return false end
  -- again, now that ensure can see :going: the pool may have come back, or come back and left
  local idle = expired(self, id)
  for _, name in ipairs(BOOKS) do
    if (d:get(id .. ":" .. name) or 0) ~= 0 then idle = false end
  end
  if idle then
    -- counters go first: a late take then fails with "not found" instead of being granted
    for _, name in ipairs(ALL) do d:delete(id .. ":" .. name) end
    each(self, "wk", function(entry)
      local token = parse(entry)
      for _, name in ipairs(BOOKS) do d:delete(id .. ":" .. token .. ":" .. name) end
    end)
    for i = 1, d:get("wk:n") or 0 do d:delete(id .. ":peak" .. i); d:delete(id .. ":came" .. i) end
    d:delete(id .. ":since")
  end
  d:replace(going, 0)
  return idle and true or false
end

return M
