local T = require "t"
local lease = require "kong.plugins.backend-guard.lease"
local it, eq, near = T.it, T.eq, T.near
local d = ngx.shared.guard
local P = { id = "P", scope = "cluster", limit = 10, fallback_limit = 2 }
local function reset(kv) d:flush_all(); d:flush_expired(); d:set("wk:n", 2); for k, v in pairs(kv or {}) do d:set("P:" .. k, v) end end
local function get(k) return d:get("P:" .. k) end
local base = { ["in"] = 0, wait = 0, peak1 = 0, peak2 = 0, rej = 0, busy_ms = 0, busy_n = 0, seq = 0, since = 100, lease = 0, ok_at = 0, base = 0 }
local function with(o) local r = {}; for k, v in pairs(base) do r[k] = v end; for k, v in pairs(o) do r[k] = v end; return r end

it("node scope: effective lease is the limit", function()
  reset(base); eq(lease.effective(d, { id = "P", scope = "node", limit = 7, fallback_limit = 1 }, 100), 7)
end)
it("never synced: 0 for 3 s, fallback after that or at the first failure", function()
  reset(base); eq(lease.effective(d, P, 102.9), 0); eq(lease.effective(d, P, 103.1), 2)
  reset(base); lease.fail(d, P); eq(lease.effective(d, P, 100.1), 2)
end)
it("synced: the lease; stale for more than 3 s: at least fallback", function()
  reset(with({ lease = 1, ok_at = 200 })); eq(lease.effective(d, P, 202.9), 1); eq(lease.effective(d, P, 203.1), 2)
  reset(with({ lease = 6, ok_at = 200 })); eq(lease.effective(d, P, 900), 6)
end)
it("a failure after a good sync does not turn on the fallback early", function()
  reset(with({ lease = 1, ok_at = 200 })); lease.fail(d, P); eq(lease.effective(d, P, 201), 1)
end)
it("effective lease never exceeds a lowered limit", function()
  reset(with({ lease = 50, ok_at = 200 })); eq(lease.effective(d, P, 200), 10)
end)
it("report numbers", function()
  reset(with({ lease = 4, ["in"] = 3, wait = 4, peak1 = 2, peak2 = 5, rej = 2, busy_ms = 1000, busy_n = 10, dirty = 1, ok_at = 100 }))
  local r = lease.report(d, P, 200)          -- S = 100 ms, w = 0.2
  eq(r.seq, 1); eq(r.held, 4); eq(r.need, 4); near(r.demand, 6.2, 1e-6)
  eq(get("peak1"), 0); eq(get("peak2"), 0); eq(get("base"), 3); eq(get("rej"), 0); eq(get("dirty"), nil); eq(get("busy_n"), 0)
  d:set("P:wait", 0); r = lease.report(d, P, 201)
  eq(r.seq, 2); eq(r.need, 3); near(r.demand, 6.2 * math.exp(-0.5), 1e-3)
end)
it("no finished request yet: w is 1", function()
  reset(with({ wait = 2, rej = 1 })); local r = lease.report(d, P, 200); eq(r.need, 2); near(r.demand, 3, 1e-6)
end)
it("service time is an EWMA with factor 0.3 and w is capped at 1", function()
  reset(with({ busy_ms = 100, busy_n = 1, wait = 10 })); eq(lease.report(d, P, 200).need, 2)      -- 100 ms
  d:set("P:busy_ms", 1100); d:set("P:busy_n", 1); eq(lease.report(d, P, 201).need, 8)              -- 400 ms
  d:set("P:busy_ms", 90000); d:set("P:busy_n", 1); eq(lease.report(d, P, 202).need, 10)
end)
it("demand is capped at limit and small demand becomes 0", function()
  reset(with({ rej = 500 })); eq(lease.report(d, P, 200).demand, 10); eq(lease.report(d, P, 212).demand, 0)
end)
it("one slot stays asked for until the refused client is back", function()
  for _, svc in ipairs({ 20, 9000 }) do for _, busy in ipairs({ 0, 3, 9 }) do
    reset(with({ ["in"] = busy, rej = 1, svc = svc, back = 203, rejected = 5, came1 = 3, came2 = 4 }))
    for i = 0, 29 do eq(lease.report(d, P, 200 + i / 10).need, busy + 1, busy .. " in use, after " .. i / 10 .. " s") end
    eq(lease.report(d, P, 203.1).need, busy, "nothing is left of it afterwards")
  end end
  reset(with({ ["in"] = 10, back = 203, rejected = 1 })); eq(lease.report(d, P, 200).need, 10)  -- never more than the limit
  reset(with({ ["in"] = 3, wait = 2, back = 203, rejected = 1 })); eq(lease.report(d, P, 200).need, 5)  -- the slot of one that waits will do
end)
it("once a request got in, the slot for a refused client is only demand, behind the need of other nodes", function()
  reset(with({ ["in"] = 3, back = 203, rejected = 5, came1 = 5, came2 = 2 }))
  for i = 0, 29 do local r = lease.report(d, P, 200 + i / 10); eq(r.need, 3); eq(r.demand, 4, "after " .. i / 10 .. " s") end
  eq(lease.report(d, P, 203.1).demand, 3, "nothing is left of it afterwards")
  reset(with({ ["in"] = 10, back = 203, rejected = 5, came1 = 5, came2 = 2 })); eq(lease.report(d, P, 200).demand, 10)  -- never more than the limit
end)
it("a request that gets in while the report is made does not make it ask for two", function()
  local slots = require "kong.plugins.backend-guard.slots"
  local at, n = 0, nil; repeat
    at, n = at + 1, 0; d:flush_all(); d:flush_expired()
    local s = slots.new(d, "w", 1, function() return 200 end); assert(s:ensure("P")); s:reject("P", 203); lease.report(d, P, 200)
    local spy = setmetatable({}, { __index = function(_, k) return function(_, ...)
      n = n + 1; if n == at then assert(s:take("P", 5) == "ok") end; return d[k](d, ...) end end })
    local r = lease.report(spy, P, 200.5); eq(r.need <= 1, true, "need " .. r.need .. ", let in at step " .. at)
  until n < at
end)
it("held is what is really running when that is above the lease", function()
  reset(with({ lease = 2, ["in"] = 5, ok_at = 100 })); eq(lease.report(d, P, 200).held, 5)
end)
it("a rejection between read and reset is not lost", function()
  reset(with({ rej = 2 }))
  local spy = setmetatable({}, { __index = function(_, k) return function(_, key, ...)
    if k == "incr" and key == "P:rej" then d:incr("P:rej", 1) end
    return d[k](d, key, ...) end end })
  lease.report(spy, P, 200); eq(get("rej"), 1)
end)
it("applies the current reply", function()
  reset(with({ lease = 4, ok_at = 100, seq = 7 })); eq(lease.apply(d, P, { 1, "7", "6", 3, 0 }, 200), "ok")
  eq(get("lease"), 6); eq(get("ok_at"), 200); eq(get("nodes"), 3); eq(get("dirty"), nil)
end)
it("a lower lease marks the pool dirty", function()
  reset(with({ lease = 4, seq = 7 })); lease.apply(d, P, { 1, "7", "2", 3, 0 }, 200); eq(get("lease"), 2); eq(get("dirty") ~= nil, true)
end)
it("a tight pool, where the lease is no more than the demand, is reported again soon", function()
  local function run(granted, demand, had)
    reset(with({ lease = had or 1, seq = 7 }))
    lease.apply(d, P, { 1, "7", granted, 3, 0 }, 200, { held = 1, own = 1, demand = demand, seq = 7 })
    return get("dirty") ~= nil
  end
  eq(run("5", 4.2), true)    -- the script gives whole slots for 4.2
  eq(run("6", 4.2), false)   -- slots are left over for all: no hurry
  eq(run("0", 0, 0), false)  -- nothing to give back
end)
it("an old reply changes nothing", function()
  reset(with({ lease = 4, ok_at = 100, seq = 8 })); eq(lease.apply(d, P, { 1, "7", "9", 3, 1 }, 200), "ignored")
  eq(get("lease"), 4); eq(get("ok_at"), 100); eq(get("recovery"), nil)
end)
it("stale raises seq, keeps the lease and asks for a new report", function()
  reset(with({ lease = 4, ok_at = 100, seq = 3 })); eq(lease.apply(d, P, { 0, "9" }, 200), "stale")
  eq(get("seq"), 9); eq(get("lease"), 4); eq(get("ok_at"), 100); eq(get("dirty") ~= nil, true)
  eq(lease.report(d, P, 201).seq, 10)
end)
it("an old stale reply never lowers seq", function()
  reset(with({ seq = 20 })); lease.apply(d, P, { 0, "9" }, 200); eq(get("seq"), 20)
end)
it("counts a recovery window", function()
  reset(with({ seq = 1 })); lease.apply(d, P, { 1, "1", "0", 1, 1 }, 200); eq(get("recovery"), 1)
end)
-- set, add and incr with an initial value may push other keys out of a full dict.
local function strict(hook)
  return setmetatable({}, { __index = function(_, k) return function(_, key, a, b)
    if k == "set" or k == "add" or (k == "incr" and b ~= nil) then error(k .. " may evict " .. key) end
    if hook then hook(k, key) end
    return d[k](d, key, a, b) end end })
end
it("never uses a call that can evict other pools", function()
  reset(with({ lease = 4, busy_n = 1, busy_ms = 9, rej = 1 })); local s = strict()
  lease.report(s, P, 200); lease.apply(s, P, { 1, "1", "2", 3, 1 }, 200); lease.apply(s, P, { 0, "9" }, 200); lease.fail(s, P)
  reset(base); lease.fail(strict(), P); eq(get("failed") ~= nil, true)
end)
it("a request that marks the pool dirty while the report is read is not lost", function()
  reset(with({ dirty = 1 })); local once
  lease.report(strict(function(k, key) if k == "get" and key == "P:in" and not once then once = true; d:set("P:dirty", 1) end end), P, 200)
  eq(get("dirty"), 1)
end)
it("without its keys there is no report", function() reset(); eq(lease.report(d, P, 200), nil) end)
it("a reply for a pool that was removed creates no keys", function()
  reset({ ["P:seq"] = nil }); d:set("P:seq", 1); eq(lease.apply(d, P, { 1, "1", "2", 3, 0 }, 200), "gone"); eq(get("lease"), nil); eq(get("ok_at"), nil)
end)
it("a peak that comes at any moment of a report is in this report or the next", function()
  for _, over in ipairs({ false, true }) do for at = 1, 40 do  -- over: the burst is over before the report goes on
    reset(with({ ["in"] = 1, peak1 = 1 })); local n = 0
    local spy = setmetatable({}, { __index = function(_, k) return function(_, ...)
      n = n + 1; if n == at then d:set("P:in", 6); if d:get("P:peak1") < 6 then d:set("P:peak1", 6) end; if over then d:set("P:in", 1) end end
      return d[k](d, ...) end end })
    local a = lease.report(spy, P, 200).demand; if n < at then break end
    d:set("P:in", 1)  -- the burst is over before the next report
    local b = lease.report(d, P, 200.1).demand; eq(math.max(a, b) >= 6, true, "call " .. at)
  end end
end)
it("a peak is not lost to a worker that stops between the steps of a take", function()
  local slots = require "kong.plugins.backend-guard.slots"
  for at = 1, 20 do for _, first in ipairs({ true, false }) do  -- first: a report runs before the worker goes on
    d:flush_all(); d:flush_expired(); local n, a = 0, nil
    local function burst(w) for _ = 1, 6 do assert(w:take("P", 10) == "ok") end; for _ = 1, 6 do w:release("P", "in", 0, 0, 200) end end
    local fast = slots.new(d, "fast", 2, function() return 100 end); assert(fast:ensure("P"))
    local on = false
    local spy = setmetatable({}, { __index = function(_, k) return function(_, ...)
      if on then n = n + 1; if n == at then burst(fast); if first then a = lease.report(d, P, 200).demand end end end
      return d[k](d, ...) end end })
    local late = slots.new(spy, "late", 1, function() return 100 end); assert(late:ensure("P")); on = true
    late:take("P", 10); if n < at then break end
    local b = lease.report(d, P, 200.1).demand
    eq(math.max(a or 0, b) >= 6, true, "call " .. at); eq(get("peak1"), 0); eq(get("peak2"), 0)
  end end
end)
it("a request that was counted for a moment and then refused does not raise the lease", function()
  reset(with({ lease = 4, ["in"] = 5, ok_at = 199 })); local r = lease.report(d, P, 200); eq(r.held, 5); d:set("P:in", 4)
  lease.apply(d, P, { 1, "1", "5", 3, 0 }, 200, r); eq(get("lease"), 4)       -- Redis gave nothing: it gave back what was held
  r = lease.report(d, P, 201); lease.apply(d, P, { 1, "2", "5", 3, 0 }, 201, r); eq(get("lease"), 5)     -- a real grant
  d:set("P:in", 6); r = lease.report(d, P, 202); lease.apply(d, P, { 1, "3", "7", 3, 0 }, 202, r); eq(get("lease"), 7)
  r = lease.report(d, P, 203); lease.apply(d, P, { 1, "4", "3", 3, 0 }, 203, r); eq(get("lease"), 3); eq(get("dirty") ~= nil, true)
end)
it("slots taken under the fallback stay usable after the first good sync", function()
  reset(with({ ["in"] = 2, failed = 1 })); local r = lease.report(d, P, 200); lease.apply(d, P, { 1, "1", "2", 3, 1 }, 200, r); eq(get("lease"), 2)
  reset(with({ ["in"] = 3, failed = 1 })); r = lease.report(d, P, 200); lease.apply(d, P, { 1, "1", "3", 3, 1 }, 200, r); eq(get("lease"), 2)
end)
T.done()
