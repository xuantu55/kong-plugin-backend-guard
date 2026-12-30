-- T2: real script on real Redis + real lease.lua, with late, reordered and lost messages, dead and returning nodes.
-- usage: model_spec.lua <redis host> <seed> <sequences>
local T = require "t"
local lease = require "kong.plugins.backend-guard.lease"
local slots = require "kong.plugins.backend-guard.slots"
local script = require "kong.plugins.backend-guard.script"
local host, seed, sequences = arg[1], tonumber(arg[2]), tonumber(arg[3])
local CLOCK = "local t = redis.call('TIME')\nlocal now = t[1] * 1000 + math.floor(t[2] / 1000)\n"
local a, b = script.source:find(CLOCK, 1, true); assert(a, "clock lines not found")
local source = script.source:sub(1, a - 1) .. "local now = tonumber(ARGV[8])\n" .. script.source:sub(b + 1)
local red = require("resty.redis"):new(); red:set_timeouts(1000, 1000, 5000); assert(red:connect(host, 6379))
local sha = assert(red:script("LOAD", source))
math.randomseed(seed); local rnd = math.random
local d = ngx.shared.guard

local function entries(key)
  local raw, out = assert(red:hgetall(key)), {}
  for i = 1, #raw, 2 do if raw[i] ~= "last" and raw[i] ~= "grace" then out[raw[i]] = tonumber(raw[i + 1]:match("^(%d+)|")) end end
  return out
end
-- seen: requests each node really had when it made the report that Redis holds now
local function total(key, seen)
  local s = 0; for id, held in pairs(entries(key)) do s = s + math.max(held, seen and seen[id] or 0) end
  return s
end

local function sequence(no)
  d:flush_all(); d:flush_expired()
  local key, now, N = ("m:{bg0}:%d:%d"):format(seed, no), 1.8e9 + rnd(1e6), rnd(1, 60)
  local fallback, nodes, wire, back, seen, names, grants = rnd(0, math.min(3, N)), {}, {}, {}, {}, 0, 0
  local function pool(n) return { id = n.id, scope = "cluster", limit = N, fallback_limit = fallback } end
  local function born()
    names = names + 1; local n = { id = "n" .. names, alive = true }
    for _, k in ipairs({ "in", "wait", "peak1", "rej", "busy_ms", "busy_n", "seq", "lease", "ok_at", "base" }) do d:set(n.id .. ":" .. k, 0) end
    d:set(n.id .. ":since", now); return n
  end
  d:set("wk:n", 1)  -- one worker a node: the report reads peak1
  for i = 1, rnd(1, 12) do nodes[i] = born() end
  local function get(n, k) return d:get(n.id .. ":" .. k) or 0 end
  local noisy = true
  local function send(n)
    local refused = noisy and get(n, "in") >= lease.effective(d, pool(n), now) and rnd() < 0.2
    if refused then d:incr(n.id .. ":in", 1) end
    local r = lease.report(d, pool(n), now)
    if refused then d:incr(n.id .. ":in", -1) end
    wire[#wire + 1] = { n = n, r = r, inflight = get(n, "in"), args = { n.id, N, fallback, r.held, r.need, r.demand, r.seq } }
  end
  -- Slots a node may use must be counted in Redis, or they would be given to someone else too.
  local function covered()
    local e = entries(key)
    for _, n in ipairs(nodes) do if e[n.id] and not n.old and get(n, "lease") > e[n.id] then error(("%s uses lease %d, Redis counts %d"):format(n.id, get(n, "lease"), e[n.id])) end end
  end
  local function serve(i)
    local m = table.remove(wire, i)
    m.args[8] = ("%.0f"):format(now * 1000)
    local reply = assert(red:evalsha(sha, 1, key, unpack(m.args)))
    if tonumber(reply[1]) == 1 then
      seen[m.n.id] = m.inflight
      -- An older report is accepted only when the entry has expired (over 5 s of silence, spec 10:
      -- the share of a cut-off node is given away). It may count too little until the next report.
      local n, seq = m.n, m.args[7]
      n.old = n.top and seq < n.top
      if n.old then assert(now - n.at > 5, "an older report replaced a live entry") else n.top = seq end
      n.at = now
      local given = tonumber(reply[3]) - m.args[4]
      if given > 0 then grants = grants + 1; assert(total(key, seen) <= m.args[2], "granted above the limit") end
    end
    back[#back + 1] = { n = m.n, r = m.r, reply = reply }
    covered()
  end
  local function deliver(i) local m = table.remove(back, i); if m.n.alive then lease.apply(d, pool(m.n), m.reply, now, m.r) end; covered() end
  for _ = 1, rnd(50, 250) do
    now = now + rnd() * (rnd() < 0.02 and 7 or 0.15)
    local i = rnd(#nodes); local n, x = nodes[i], rnd()
    if x < 0.35 then
      local v = get(n, "in") + 1
      if v <= lease.effective(d, pool(n), now) then d:set(n.id .. ":in", v); if v > get(n, "peak1") then d:set(n.id .. ":peak1", v) end
      else d:incr(n.id .. ":rej", 1) end
    elseif x < 0.5 then if get(n, "in") > 0 then d:incr(n.id .. ":in", -1); d:incr(n.id .. ":busy_ms", rnd(5, 900)); d:incr(n.id .. ":busy_n", 1) end
    elseif x < 0.65 then send(n)
    elseif x < 0.80 then if #wire > 0 then serve(rnd(#wire)) end
    elseif x < 0.92 then if #back > 0 then deliver(rnd(#back)) end
    elseif x < 0.94 then if #wire > 0 then table.remove(wire, rnd(#wire)) end
    elseif x < 0.96 then if #back > 0 then table.remove(back, rnd(#back)) end
    elseif x < 0.97 then n.alive = false; nodes[i] = born()
    elseif x < 0.98 then N = math.max(1, math.floor(N * (0.5 + rnd()))); fallback = math.min(fallback, N)
    end
  end
  -- Noise ends and late messages arrive. Convergence is counted in 3 reports per node. Even sequences: 7 s of
  -- silence first, so the recovery window (2 s) opens again and Redis lowers no lease before the count starts.
  noisy = false
  while #wire > 0 do serve(1) end
  while #back > 0 do deliver(1) end
  local function round() for _, n in ipairs(nodes) do now = now + 0.5 / #nodes; send(n); serve(1); deliver(1) end end
  -- requests above the lease end before each report
  local function settle()
    for _ = 1, 3 do
      for _, n in ipairs(nodes) do d:set(n.id .. ":in", math.min(get(n, "in"), lease.effective(d, pool(n), now))) end
      round()
    end
  end
  -- Redis lowers no lease while the window is open. Odd sequences may be in one, even ones open one.
  if no % 2 == 0 then now = now + 7 end
  local last = tonumber(red:hget(key, "last") or 0) / 1000
  if now + 0.5 - last > 1.5 then now = math.max(now, last + 1.6); round() end  -- it opens now, not during the count
  local grace = tonumber(red:hget(key, "grace") or 0) / 1000
  while now + 0.5 < grace do round() end
  now = math.max(now, grace); settle()
  -- dead nodes may still have an entry for 5 s, so count the live ones here; nothing may be granted meanwhile (serve checks)
  local e, live = entries(key), 0
  for _, n in ipairs(nodes) do live = live + e[n.id] end
  assert(live <= N, ("live nodes hold %d > %d after 3 reports"):format(live, N))
  for _ = 1, 16 do round() end  -- dead nodes expire
  settle()
  local s = total(key); assert(s <= N, ("still %d > %d after 3 reports"):format(s, N))
  -- The limit falls when all is quiet; requests above the lease end.
  N = math.max(1, math.floor(N / 2)); fallback = math.min(fallback, N)
  settle()
  s = total(key); assert(s <= N, ("%d > %d, 3 reports after the limit fell"):format(s, N))
  red:del(key); return grants
end

-- Redis is healthy, the backend is full, and now and then a report sees a request that is counted for a
-- moment before it is refused (slots.lua, take). Spec 10: nothing may be added to the limit, at any step.
local function healthy(no)
  d:flush_all(); d:flush_expired(); d:set("wk:n", 1)
  local key, now, N, nodes = ("h:{bg0}:%d:%d"):format(seed, no), 1.8e9, rnd(4, 60), {}
  for i = 1, rnd(2, 6) do
    nodes[i] = { id = "n" .. i, scope = "cluster", limit = N, fallback_limit = 0 }
    for _, k in ipairs({ "in", "wait", "peak1", "rej", "busy_ms", "busy_n", "seq", "lease", "ok_at", "base" }) do d:set("n" .. i .. ":" .. k, 0) end
    d:set("n" .. i .. ":since", now)
  end
  for step = 1, 400 do
    now = now + rnd() * 0.1; local p, x = nodes[rnd(#nodes)], rnd()
    for _, q in ipairs(nodes) do if now - (d:get(q.id .. ":sent_at") or now) > 1 then p, x = q, 1 end end  -- nobody is silent
    local k = p.id .. ":in"
    if x < 0.5 then
      if d:get(k) < lease.effective(d, p, now) then d:incr(k, 1) else d:incr(p.id .. ":rej", 1) end
    elseif x < 0.7 then if d:get(k) > 0 then d:incr(k, -1) end
    else
      local refused = d:get(k) >= lease.effective(d, p, now) and rnd() < 0.3
      if refused then d:incr(k, 1) end
      local r = lease.report(d, p, now)
      if refused then d:incr(k, -1) end
      lease.apply(d, p, assert(red:evalsha(sha, 1, key, p.id, N, 0, r.held, r.need, r.demand, r.seq, ("%.0f"):format(now * 1000))), now, r)
    end
    local sum = 0; for _, q in ipairs(nodes) do sum = sum + d:get(q.id .. ":in") end
    assert(sum <= N, ("%d in flight > %d at step %d"):format(sum, N, step))
  end
  red:del(key)
end
T.it(("seed %d: %d healthy sequences"):format(seed, sequences), function()
  for i = 1, sequences do local ok, e = pcall(healthy, i); if not ok then error("sequence " .. i .. ": " .. e) end end
end)

-- hold_timeout 0: some slots are free, fewer than there are nodes, and one client asks again each time it was told
-- to (Retry-After 1 to 2 s). It must get in the second time, whatever the others hold, and nobody goes over the limit.
local function comes_back(no)
  d:flush_all(); d:flush_expired(); d:set("wk:n", 1)
  local key, now, count, nodes, busy = ("b:{bg0}:%d:%d"):format(seed, no), 1.8e9, rnd(2, 12), {}, 0
  for i = 1, count do
    local n = { id = "n" .. i, scope = "cluster", fallback_limit = 0, runs = rnd(0, 30), at = now + rnd() * 0.1 }
    for _, k in ipairs({ "in", "wait", "peak1", "rej", "busy_ms", "busy_n", "seq", "lease", "ok_at", "base", "back" }) do d:set(n.id .. ":" .. k, 0) end
    d:set(n.id .. ":since", now); d:set(n.id .. ":svc", rnd(5, 900)); nodes[i], busy = n, busy + n.runs
  end
  local N = busy + rnd(1, count - 1); for _, n in ipairs(nodes) do n.limit = N end
  local me, tries, ask = nodes[rnd(count)], 0, now + 8
  local S = slots.new(d, "w", 1, function() return now end); assert(S:register())
  for _, n in ipairs(nodes) do assert(S:ensure(n.id)) end
  while tries < 2 do
    now = now + 0.01
    for _, n in ipairs(nodes) do
      local k, sent = n.id .. ":", d:get(n.id .. ":sent_at") or 0
      if now >= n.at then  -- the loop of sync.lua
        n.at = now + 0.1
        if now - sent >= 0.5 or (d:get(k .. "dirty") and now - sent >= 0.099) then
          local r = lease.report(d, n, now)
          lease.apply(d, n, assert(red:evalsha(sha, 1, key, n.id, N, 0, r.held, r.need, r.demand, r.seq, ("%.0f"):format(now * 1000))), now, r)
          d:set(k .. "in", math.min(n.runs, lease.effective(d, n, now)))
          if d:get(k .. "in") < n.runs then d:incr(k .. "rej", 1); d:set(k .. "dirty", 1) end
        end
      end
    end
    local sum = 0; for _, n in ipairs(nodes) do sum = sum + d:get(n.id .. ":in") end
    assert(sum <= N, "over the limit")
    if now >= ask then
      assert(sum == busy, "the long requests are not all in"); tries = tries + 1
      if me.runs + 1 <= lease.effective(d, me, now) then break end
      assert(tries < 2, ("%d nodes, %d of %d in use, %d of them here: refused again"):format(count, busy, N, me.runs))
      S:reject(me.id, now + 3); d:set(me.id .. ":dirty", 1); ask = now + 1 + rnd()
      -- Others may have used one slot more until just now, or a client that they refused may have come back and be
      -- done. Nobody asks there any more, so neither may keep the slot.
      for _, n in ipairs(nodes) do
        local x = n == me and 1 or rnd()
        if x < 0.3 then d:set(n.id .. ":demand", math.min(N, n.runs + 1))
        elseif x < 0.6 then S:reject(n.id, now + 3); assert(S:take(n.id, N + 1) == "ok"); S:release(n.id, "in", now, now) end
      end
    end
  end
  red:del(key)
end
T.it(("seed %d: %d times a refused client comes back"):format(seed, sequences / 3), function()
  for i = 1, sequences / 3 do local ok, e = pcall(comes_back, i); if not ok then error("sequence " .. i .. ": " .. e) end end
end)

T.it(("seed %d: %d sequences"):format(seed, sequences), function()
  local g = 0; for i = 1, sequences do local ok, r = pcall(sequence, i); if not ok then error("sequence " .. i .. ": " .. r) end g = g + r end
  T.eq(g > sequences, true, "grants seen " .. g)
end)
T.done()
