local T = require "t"
local slots = require "kong.plugins.backend-guard.slots"
local lease = require "kong.plugins.backend-guard.lease"
local it, eq = T.it, T.eq
local d = ngx.shared.guard
local now = 1000
local function fresh(token, pid) local s = slots.new(d, token or "w1", pid or 11, function() return now end); s:register(); s:ensure("P"); return s end
local function reset() d:flush_all(); d:flush_expired(); now = 1000 end
local function get(k) return d:get("P:" .. k) end

it("takes up to the lease, then says full and leaves the count unchanged", function()
  reset(); local s = fresh()
  eq(s:take("P", 2), "ok"); eq(s:take("P", 2), "ok"); eq(s:take("P", 2), "full")
  eq(get("in"), 2); eq(get("w1:in"), 2); eq(get("peak1"), 2)
end)
it("lease 0 gives nothing", function() reset(); local s = fresh(); eq(s:take("P", 0), "full"); eq(get("in"), 0) end)
it("release returns the slot and records duration, 499 counts as aborted", function()
  reset(); local s = fresh(); s:take("P", 1); s:release("P", "in", 1000, 1000.25, 499)
  eq(get("in"), 0); eq(get("w1:in"), 0); eq(get("busy_ms"), 250); eq(get("busy_n"), 1); eq(get("aborted"), 1)
  eq(s:take("P", 1), "ok")
end)
it("missing keys are an error, never a silent grant", function()
  reset(); local s = fresh(); d:delete("P:in")
  local r, err = s:take("P", 5); eq(r, nil); eq(err, "not found")
end)
it("missing worker book gives the counter back", function()
  reset(); local s = fresh(); d:delete("P:w1:in")
  local r = s:take("P", 5); eq(r, nil); eq(get("in"), 0)
end)
it("ensure does not reset live counters", function()
  reset(); local s = fresh(); s:take("P", 5); s:ensure("P"); eq(get("in"), 1)
end)
it("ensure reports a full dict", function()
  local t = ngx.shared.tiny; local s = slots.new(t, "w1", 11, function() return now end); s:register()
  local failed; for i = 1, 500 do local ok, err = s:ensure("pool-" .. i); if not ok then failed = err break end end
  eq(failed, "no memory")
end)
it("over-limit traffic in dry-run is counted apart from inflight", function()
  reset(); local s = fresh(); s:over("P")
  eq(get("over"), 1); eq(get("w1:over"), 1); eq(get("in"), 0); eq(get("rej"), 1); eq(get("would_reject"), 1)
  s:release("P", "over", 1000, 1001, 200); eq(get("over"), 0); eq(get("w1:over"), 0)
end)
it("waiting room is bounded by hold_max", function()
  reset(); local s = fresh()
  eq(s:wait_enter("P", 2), true); eq(s:wait_enter("P", 2), true); eq(s:wait_enter("P", 2), false); eq(get("wait"), 2)
  s:wait_leave("P"); eq(get("wait"), 1); eq(get("w1:wait"), 1)
end)
it("reject remembers the latest time at which a refused client comes back", function()
  reset(); local s = fresh(); eq(get("back"), 0); s:reject("P"); eq(get("back"), 0)
  s:reject("P", 1003); s:reject("P", 1002); s:reject("P"); eq(get("back"), 1003); s:reject("P", 1004); eq(get("back"), 1004)
  eq(get("rejected"), 5)
end)
it("a request that gets in may be the refused client: it notes how many were refused before it", function()
  reset(); local s = fresh(); eq(get("came1"), 0); s:reject("P", 1003); s:take("P", 0); eq(get("came1"), 0, "nobody got in")
  s:take("P", 5); eq(get("came1"), 1); s:reject("P", 1004); s:reject("P"); eq(get("came1"), 1); s:take("P", 5); eq(get("came1"), 3)
end)
it("a refusal while another worker takes a slot counts, and an admission after it too, whatever the step", function()
  local P, step, at, act = { id = "P", scope = "cluster", limit = 9, fallback_limit = 0 }, nil, nil, nil
  local slow = setmetatable({}, { __index = function(_, name) return function(_, ...)
    step = step + 1; if step == at then act() end
    return d[name](d, ...)
  end end })
  local function run(n, other)  -- the report 2.5 s after a take during which, at step n, the other worker did something
    reset(); local s, s2 = fresh(), fresh("w2", 22); s:reject("P", 999)
    s.d, step, at, act = slow, 0, n, function() other(s2) end; eq(s:take("P", 5), "ok"); s.d = d
    if step < n then other(s2) end
    lease.report(d, P, 1000); return lease.report(d, P, 1002.5), step < n
  end
  local n, needs, last = 0, 0, false
  repeat
    n = n + 1; local r; r, last = run(n, function(s) s:reject("P", 1003) end)
    eq(math.max(r.need, r.demand), 2, "refused at step " .. n); if r.need == 2 then needs = needs + 1 end
    r = run(n, function(s) s:reject("P", 1003); eq(s:take("P", 5), "ok"); s:release("P", "in", 1000, 1000, 200) end)
    eq(r.need, 1, "refused and another one let in at step " .. n); eq(r.demand, 2)
  until last
  eq(needs > 1, true, "a refusal after the last read is still need")
end)
it("reject feeds demand and the public counter", function()
  reset(); local s = fresh(); s:reject("P"); eq(get("rej"), 1); eq(get("rejected"), 1)
end)
it("reclaims every book of a dead worker once, and only that worker", function()
  reset(); local a, b = fresh("w1", 11), fresh("w2", 22)
  a:take("P", 9); a:take("P", 9); a:wait_enter("P", 9); a:over("P"); b:take("P", 9)
  local alive = function(pid) return pid == 22 end
  eq(b:reclaim(alive), 2); eq(get("in"), 1); eq(get("wait"), 0); eq(get("over"), 0); eq(get("reclaimed"), 2)
  eq(b:reclaim(alive), 0); eq(get("in"), 1)
end)
it("a reused pid does not hide the old worker's book from its own token", function()
  reset(); local a = fresh("old", 11); a:take("P", 9); local b = fresh("new", 11); b:take("P", 9)
  eq(get("old:in"), 1); eq(get("new:in"), 1)
end)
it("the worker list does not grow with restarts", function()
  reset(); local s = fresh("live", 1)
  for i = 1, 300 do fresh("x" .. i, 1000 + i); s:reclaim(function(pid) return pid == 1 end) end
  local reads = 0
  local spy = setmetatable({}, { __index = function(_, k) return function(_, ...) if k == "get" then reads = reads + 1 end return d[k](d, ...) end end })
  slots.new(spy, "live", 1, function() return now end):reclaim(function(pid) return pid == 1 end)
  eq(reads < 20, true, "reads after cleanup " .. reads)
end)
it("removed pool is deleted only when idle and 60 s old", function()
  reset(); local s = fresh(); s:take("P", 1); s:retire("P")
  now = 1100; eq(s:drop_if_idle("P"), false)
  s:release("P", "in", 1000, 1100, 200); eq(s:drop_if_idle("P"), true); eq(get("in"), nil); eq(get("came1"), nil); eq(get("peak1"), nil)
  s:ensure("P"); s:retire("P"); now = 1159; eq(s:drop_if_idle("P"), false); now = 1161; eq(s:drop_if_idle("P"), true)
end)
it("ensure creates the counters that lease only increments", function()
  reset(); fresh(); eq(get("seq"), 0); eq(get("recovery"), 0)
end)
it("a pool that a worker adds just before it dies is reclaimed too", function()
  reset(); local a, b = fresh("a", 1), fresh("b", 2); a:ensure("Q"); local asked = false
  local alive = function(pid)
    if pid == 2 and not asked then asked = true; b:ensure("Z"); eq(b:take("Z", 1), "ok") end
    return pid ~= 2
  end
  eq(a:reclaim(alive), 1); eq(d:get("Z:in"), 0)
end)
it("two workers that add entries at the same moment both get in", function()
  for at = 1, 30 do
    reset(); local a = slots.new(d, "a", 1, function() return now end); local n, fired = 0, false
    local spy = setmetatable({}, { __index = function(_, k) return function(_, ...)
      n = n + 1; if n == at then fired = true; a:register(); a:ensure("Q") end
      return d[k](d, ...) end end })
    local b = slots.new(spy, "b", 2, function() return now end); b:register(); eq(b:ensure("P"), true)
    if not fired then break end
    local l = a:known(); table.sort(l); eq(l, { "P", "Q" }, "call " .. at)
    b:take("P", 1); eq(a:reclaim(function(pid) return pid == 1 end), 1, "call " .. at)
  end
end)
it("every worker can list the pools, also the ones that left the config before it started", function()
  reset(); local a = fresh("a", 1); a:ensure("Q"); a:ensure("Q"); fresh("b", 2)
  local c = slots.new(d, "c", 3, function() return now end)
  local l = c:known(); table.sort(l); eq(l, { "P", "Q" }); l = c:known(); table.sort(l); eq(l, { "P", "Q" })
  c:retire("Q"); now = now + 61; eq(c:drop_if_idle("Q"), true); eq(c:known(), { "P" })
  a:ensure("Q"); l = c:known(); table.sort(l); eq(l, { "P", "Q" })
end)
it("the lease is read after the slot is counted, so a report in between already holds the slot", function()
  reset(); local s = fresh(); local seen
  eq(s:take("P", function() seen = get("in"); return 0 end), "full"); eq(seen, 1); eq(get("in"), 0)
  eq(s:take("P", function() return 1 end), "ok")
end)
it("a pool is never in use without being in the list", function()
  reset(); local n = 0
  -- the worker dies, or the dict is full, at the n-th write of ensure
  for stop = 1, 100 do
    reset(); local writes = 0
    local spy = setmetatable({}, { __index = function(_, k) return function(_, ...)
      if k ~= "get" then writes = writes + 1; if writes == stop then error("killed") end end
      return d[k](d, ...) end end })
    local s = slots.new(spy, "a", 1, function() return now end)
    if pcall(s.ensure, s, "P") then n = stop break end
    local b = slots.new(d, "b", 2, function() return now end)
    eq(b:ensure("P"), true, "stop " .. stop); eq(b:known(), { "P" }, "stop " .. stop)
  end
  eq(n > 20, true, "writes " .. n)
end)
it("a pool that comes and goes takes one place in the list, and leaves 3 keys", function()
  reset(); local a, b = fresh("a", 1), fresh("b", 2); local before = #d:get_keys(0)
  for _ = 1, 50 do a:ensure("x"); b:ensure("x"); a:retire("x"); now = now + 61; eq(a:drop_if_idle("x"), true) end
  eq(d:get("pl:n"), 2); eq(#d:get_keys(0), before + 3); eq(a:known(), { "P" })
  local calls = 0  -- a pool that is gone costs a reader next to nothing
  local spy = setmetatable({}, { __index = function(_, k) return function(_, ...) calls = calls + 1; return d[k](d, ...) end end })
  eq(slots.new(spy, "a", 1, function() return now end):drop_if_idle("x"), true); eq(calls, 1)
end)
it("a pool that came back and left again during the removal starts its 60 s again", function()
  reset(); local a, b = fresh("a", 1), fresh("b", 2); a:retire("P"); now = now + 61; local done = false
  local spy = setmetatable({}, { __index = function(_, k) return function(_, key, ...)
    local r, err = d[k](d, key, ...)
    if k == "get" and key == "P:retired" and not done then done = true; b:ensure("P"); b:retire("P") end
    return r, err end end })
  eq(slots.new(spy, "a", 1, function() return now end):drop_if_idle("P"), false); eq(get("in"), 0); eq(b:take("P", 1), "ok")
end)
it("a removal that died in the middle does not block the pool for good", function()
  reset(); local s = fresh(); d:set("P:going", now); eq((s:ensure("P")), nil); now = now + 6; eq(s:ensure("P"), true); eq(get("going"), 0)
end)
it("a removal killed at any write is finished by the next owner", function()
  local n = 0
  for stop = 1, 200 do
    reset(); local s = fresh("a", 1); fresh("b", 2); s:retire("P"); now = now + 61; local writes = 0
    local spy = setmetatable({}, { __index = function(_, k) return function(_, ...)
      if k ~= "get" then writes = writes + 1; if writes == stop then error("killed") end end
      return d[k](d, ...) end end })
    if pcall(slots.drop_if_idle, slots.new(spy, "a", 1, function() return now end), "P") then n = stop break end
    local b = slots.new(d, "b", 2, function() return now end)
    for _, id in ipairs(b:known()) do b:drop_if_idle(id) end
    for _, k in ipairs(d:get_keys(0)) do
      eq(k:sub(1, 2) == "P:" and k ~= "P:going" and k ~= "P:retired", false, "stop " .. stop .. " left " .. k)
    end
  end
  eq(n > 20, true, "writes " .. n)
end)
it("a pool added while its removal ends can be removed again", function()
  for at = 1, 200 do
    reset(); local a = fresh("a", 1); fresh("b", 2); a:retire("P"); now = now + 61; local n, fired = 0, false
    local spy = setmetatable({}, { __index = function(_, k) return function(_, ...)
      n = n + 1; if n == at then fired = true; a:drop_if_idle("P") end
      return d[k](d, ...) end end })
    local b = slots.new(spy, "b", 2, function() return now end)
    if not b:ensure("P") then eq(b:ensure("P"), true, "call " .. at) end
    if not fired then break end
    eq(b:take("P", 1), "ok", "call " .. at); b:release("P", "in", 0, 0, 200)
    a:retire("P"); now = now + 61; eq(a:drop_if_idle("P"), true, "call " .. at)
  end
end)
it("a full dict still lets a pool retire and go", function()
  reset(); local s = fresh(); local full = setmetatable({}, { __index = function(_, k) return function(_, ...)
    if k:find("^safe_") then return false, "no memory" end return d[k](d, ...) end end })
  s = slots.new(full, "w1", 11, function() return now end); s:retire("P"); now = now + 61; eq(s:drop_if_idle("P"), true); eq(get("in"), nil)
end)
it("a full dict that refused a new pool lets it go while it is still full", function()
  for stop = 1, 200 do
    reset(); fresh("b", 2); local n = 0
    local full = setmetatable({}, { __index = function(_, k) return function(_, ...)
      if k:find("^safe_") then n = n + 1; if n >= stop then return false, "no memory" end end
      return d[k](d, ...) end end })
    local s = slots.new(full, "a", 1, function() return now end)
    if s:ensure("Q") then break end
    for _ = 1, 2 do for _, id in ipairs(s:known()) do if id == "Q" then s:retire(id); s:drop_if_idle(id) end end; now = now + 61 end
    for _, k in ipairs(d:get_keys(0)) do eq(k:sub(1, 2) == "Q:" and k ~= "Q:going" and k ~= "Q:retired", false, "stop " .. stop .. " left " .. k) end
    eq(s:known(), { "P" }, "stop " .. stop)
  end
end)
it("a pool added while a half made one is swept stays in the list, with all its keys", function()
  for at = 1, 200 do
    reset(); local b, fired, n = fresh("b", 2), false, 0; assert(d:safe_add("pl:2", "Q")); d:set("pl:n", 2)
    local spy = setmetatable({}, { __index = function(_, k) return function(_, ...)
      n = n + 1; if n == at then fired = true; b:ensure("Q") end
      return d[k](d, ...) end end })
    slots.new(spy, "a", 1, function() return now end):drop_if_idle("Q")
    if not fired then break end
    eq(b:ensure("Q"), true, "call " .. at); eq(b:take("Q", 1), "ok", "call " .. at)
    local l = b:known(); table.sort(l); eq(l, { "P", "Q" }, "call " .. at)
  end
end)
it("a removal killed while another worker sets the pool up leaves no slot outside the list", function()
  local all
  for at = 1, 200 do  -- b runs before call `at` of the removal, which is killed there
    reset(); local s, b = fresh("a", 1), fresh("b", 2); s:retire("P"); now = now + 61; local n = 0
    local spy = setmetatable({}, { __index = function(_, k) return function(_, ...)
      n = n + 1
      if n == at then b:ensure("P") elseif n == at + 1 then error("killed") end
      return d[k](d, ...) end end })
    pcall(slots.drop_if_idle, slots.new(spy, "a", 1, function() return now end), "P")
    if b:take("P", 1) == "ok" then
      eq(b:known(), { "P" }, "call " .. at)
      eq(slots.new(d, "c", 3, function() return now end):reclaim(function(pid) return pid ~= 2 end), 1, "call " .. at)
    end
    if n < at then all = true break end
  end
  eq(all, true)
end)
it("a worker remembers no pool that left the config", function()
  reset(); local a = fresh("a", 1); for i = 1, 20 do a:ensure("x" .. i); a:retire("x" .. i) end
  local n = 0; for _ in pairs(a.listed) do n = n + 1 end; eq(n, 1)
end)
it("a full dict that refuses a new pool keeps no key of it", function()
  -- the n-th allocation fails, and all after it
  for stop = 1, 200 do
    reset(); fresh("b", 2); local n = 0
    local spy = setmetatable({}, { __index = function(_, k) return function(_, ...)
      if k:find("^safe_") then n = n + 1; if n >= stop then return false, "no memory" end end
      return d[k](d, ...) end end })
    local s = slots.new(spy, "a", 1, function() return now end)
    if s:ensure("Q") then break end
    if d:get("Q:seq") then for _, k in ipairs({ "in", "since", "lease", "ok_at" }) do eq(d:get("Q:" .. k) ~= nil, true, k .. " missing, stop " .. stop) end end
    local b = slots.new(d, "b", 2, function() return now end)
    for _, id in ipairs(b:known()) do if id == "Q" then b:retire(id) end end
    now = now + 61; for _, id in ipairs(b:known()) do b:drop_if_idle(id) end
    for _, k in ipairs(d:get_keys(0)) do eq(k:sub(1, 2) == "Q:" and k ~= "Q:going" and k ~= "Q:retired", false, "stop " .. stop .. " left " .. k) end
    eq(b:known(), { "P" }, "stop " .. stop)
  end
end)
it("a pool that comes back while it is being removed is kept", function()
  reset(); local a, b = fresh("a", 1), fresh("b", 2); a:retire("P"); now = now + 61
  -- b gets the pool back at the moment a has looked at :retired for the first time
  local back = false
  local spy = setmetatable({}, { __index = function(_, k) return function(_, key, ...)
    local r, err = d[k](d, key, ...)
    if k == "get" and key == "P:retired" and not back then back = true; b:ensure("P"); eq(b:take("P", 5), "ok") end
    return r, err
  end end })
  eq(slots.new(spy, "a", 1, function() return now end):drop_if_idle("P"), false); eq(get("in"), 1); eq(get("b:in"), 1)
end)
it("a pool is not set up while it is being removed", function()
  reset(); local s = fresh(); s:retire("P"); now = now + 61; local seen
  local spy = setmetatable({}, { __index = function(_, k) return function(_, key, ...)
    if k == "delete" and seen == nil then seen = false; seen = fresh and slots.new(d, "b", 2, function() return now end):ensure("P") or "refused" end
    return d[k](d, key, ...)
  end end })
  slots.new(spy, "w1", 11, function() return now end):drop_if_idle("P"); eq(seen, "refused")
  eq(s:ensure("P"), true); eq(s:take("P", 1), "ok")
end)
it("a pool that another worker sets up at any moment of a removal is listed as long as it has a slot", function()
  local all
  for _, half in ipairs({ true, false }) do  -- half: only the entry in the list, no other key
    for at = 1, 200 do
      reset(); local b, n, set = fresh("b", 2), 0, nil; b:ensure("Q")
      if half then for _, k in ipairs(d:get_keys(0)) do if k:sub(1, 2) == "Q:" then d:delete(k) end end
      else b:retire("Q"); now = now + 61 end
      b = slots.new(d, "b", 2, function() return now end)
      local spy = setmetatable({}, { __index = function(_, k) return function(_, ...)
        n = n + 1; if n == at then set = b:ensure("Q") end
        return d[k](d, ...) end end })
      local a = slots.new(spy, "a", 1, function() return now end); a:drop_if_idle("Q")
      if n < at then all = true break end
      if set and b:take("Q", 1) == "ok" then
        local l = b:known(); table.sort(l); eq(l, { "P", "Q" }, "call " .. at)
        eq(slots.new(d, "c", 3, function() return now end):reclaim(function(pid) return pid ~= 2 end), 1, "call " .. at)
      end
    end
  end
  eq(all, true)
end)
it("a worker whose pid went to another process is dead", function()
  reset(); local a = slots.new(d, "a", 11, function() return now end, "500"); a:ensure("P"); a:take("P", 1)
  local b = slots.new(d, "b", 22, function() return now end, "600"); b:ensure("P")
  local start = "500"
  local alive = function(pid, at) return pid == 22 or at == nil or at == start end
  eq(b:reclaim(alive), 0); start = "900"; eq(b:reclaim(alive), 1); eq(get("in"), 0)
end)
it("a worker entry without a start time, as an earlier version wrote it, is reclaimed too", function()
  reset(); local a = fresh("a", 11); a:take("P", 5); d:set("wk:1", "a|11")
  local b = fresh("b", 22)
  eq(b:reclaim(function(pid) return pid == 11 end), 0); eq(d:get("wk:1"), "a|11")
  eq(b:reclaim(function(pid) return pid == 22 end), 1); eq(get("in"), 0); eq(get("a:in"), nil); eq(d:get("wk:1"), nil)
end)
T.done()
