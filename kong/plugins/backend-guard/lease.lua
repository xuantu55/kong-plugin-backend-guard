local max, min, ceil, exp = math.max, math.min, math.ceil, math.exp

local STALE_AFTER = 3     -- s without a good sync before the fallback applies
local EWMA = 0.3
local FULL_WAIT_MS = 500  -- service time at which a waiting request counts fully
local DECAY = 2           -- s, time constant of the demand memory
local DEMAND_FLOOR = 0.05

local _M = {}

local function key(pool, name) return pool.id .. ":" .. name end

local function num(dict, pool, name) return dict:get(key(pool, name)) or 0 end

-- safe_*: a full dict must refuse the write, not push out keys of other pools
local function put(dict, pool, name, v) return dict:safe_set(key(pool, name), v) end

-- Time of the last good sync, nil when there was none.
function _M.ok_at(dict, id)
  local at = dict:get(id .. ":ok_at")
  if at and at > 0 then return at end
end

function _M.effective(dict, pool, now)
  local limit = pool.limit
  if pool.scope == "node" then return limit end

  local ok_at = _M.ok_at(dict, pool.id)
  local v
  if ok_at then
    v = num(dict, pool, "lease")
    if now - ok_at > STALE_AFTER then v = max(v, pool.fallback_limit) end
  else
    local since = dict:get(key(pool, "since"))
    if dict:get(key(pool, "failed")) or (since and now - since > STALE_AFTER) then
      v = pool.fallback_limit
    else
      v = 0
    end
  end
  return min(v, limit)
end

function _M.report(dict, pool, now)
  -- seq first: a reply to this report must never match an older seq
  local seq = dict:incr(key(pool, "seq"), 1)
  if not seq then return nil end  -- pool was dropped, or never created
  -- cleared before the reads: a request marking the pool from here on is reported next time
  dict:delete(key(pool, "dirty"))

  local lease = num(dict, pool, "lease")
  -- The peak since the last report starts at `base`, what was in flight then. Each worker keeps its
  -- own (slots.lua). incr takes the value away and tells what it was in one step, so a peak that
  -- the worker writes meanwhile is not lost. `in` is read after that.
  local peak = 0
  for i = 1, dict:get("wk:n") or 0 do
    local k = key(pool, "peak" .. i)
    local taken = dict:get(k)
    while taken and taken ~= 0 do
      local rest = dict:incr(k, -taken)
      peak = max(peak, taken + (rest or 0))
      taken = rest
    end
  end
  local inflight = num(dict, pool, "in")
  peak = max(peak, num(dict, pool, "base"), inflight)
  dict:replace(key(pool, "base"), inflight)
  local wait = num(dict, pool, "wait")
  local rej = num(dict, pool, "rej")
  local busy_ms = num(dict, pool, "busy_ms")
  local busy_n = num(dict, pool, "busy_n")
  local old_demand = num(dict, pool, "demand")
  local sent_at = dict:get(key(pool, "sent_at"))

  local s = dict:get(key(pool, "svc"))
  if busy_n > 0 then
    local sample = busy_ms / busy_n
    s = s and (EWMA * sample + (1 - EWMA) * s) or sample
    put(dict, pool, "svc", s)
  end
  local w = s and min(1, s / FULL_WAIT_MS) or 1

  local dt = sent_at and max(0, now - sent_at) or 0
  local raw = peak + (wait + rej) * w
  local demand = max(raw, old_demand * exp(-dt / DECAY))
  if demand < DEMAND_FLOOR then demand = 0 end
  demand = min(demand, pool.limit)

  -- subtract what was read; concurrent writers keep their increments
  if rej > 0 then dict:incr(key(pool, "rej"), -rej) end
  if busy_n > 0 then
    dict:incr(key(pool, "busy_ms"), -busy_ms)
    dict:incr(key(pool, "busy_n"), -busy_n)
  end
  put(dict, pool, "demand", demand)
  put(dict, pool, "sent_at", now)

  local need = inflight + ceil(wait * w)
  -- A client that was refused comes back when its Retry-After is over. What its refusal added to demand has
  -- faded long before that, and with it the slot. So until then it counts like one that waits here. Once a
  -- request got in, that may have been the client: then it is only demand, behind the need of other nodes.
  if num(dict, pool, "back") > now then
    -- Read after `in`: a request that `in` counts must not be taken for one that is still to come.
    local more, came = min(inflight + 1, pool.limit), 0
    for i = 1, dict:get("wk:n") or 0 do came = max(came, num(dict, pool, "came" .. i)) end
    if num(dict, pool, "rejected") > came then need = max(need, more) else demand = max(demand, more) end
  end

  return {
    held = max(lease, inflight),
    own = _M.effective(dict, pool, now),
    need = need,
    demand = demand,
    seq = seq,
  }
end

-- sent: the report that this is the reply to
function _M.apply(dict, pool, reply, now, sent)
  local cur = num(dict, pool, "seq")

  if reply[1] ~= 1 then
    -- Redis holds a newer seq than ours: catch up and report again
    local theirs = tonumber(reply[2]) or 0
    if theirs > cur then put(dict, pool, "seq", theirs) end
    put(dict, pool, "dirty", 1)
    return "stale"
  end

  if tonumber(reply[2]) ~= cur then return "ignored" end

  local lease = tonumber(reply[3])
  -- Up to `held` nothing was granted, Redis only gave our own number back. `in` may have had requests
  -- in it that were refused a moment later (slots.lua, take): they must not become slots.
  if sent and lease <= sent.held then lease = min(lease, sent.own) end
  local old = num(dict, pool, "lease")
  -- in place, so a full dict cannot refuse it; it fails only when the pool was removed meanwhile
  if not (dict:replace(key(pool, "lease"), lease) and dict:replace(key(pool, "ok_at"), now)) then return "gone" end
  put(dict, pool, "nodes", tonumber(reply[4]))
  -- Tight: the script had nothing left to share out beyond the demand. A slot that this node stops
  -- using is then missing on another node until the next report, so that one must come soon.
  local tight = sent and lease > 0 and lease <= ceil(sent.demand)
  if lease < old or tight then put(dict, pool, "dirty", 1) end
  if reply[5] == 1 then
    dict:safe_add(key(pool, "recovery"), 0)
    dict:incr(key(pool, "recovery"), 1)
  end
  return "ok"
end

function _M.fail(dict, pool)
  if not _M.ok_at(dict, pool.id) then put(dict, pool, "failed", 1) end
end

return _M
