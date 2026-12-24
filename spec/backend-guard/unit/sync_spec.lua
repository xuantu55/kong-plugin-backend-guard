local T = require "t"
local sync = require "kong.plugins.backend-guard.sync"
local slots = require "kong.plugins.backend-guard.slots"
local it, eq = T.it, T.eq
local d = ngx.shared.guard
local now, tokens = nil, 0
-- A registered worker; every call is a new one, also with the same pid.
-- list: the pools it serves, as { redis_hash, shard } or as pools.
local function worker(pid, dict, start, list)
  tokens = tokens + 1
  local w = slots.new(dict or d, "t" .. tokens, pid, function() return now end, start)
  w:register()
  for _, p in ipairs(list or {}) do w:ensure("note", p.redis_hash or p[1], p.shard or p[2]) end
  return w
end
local function pool(id, shard, redis_hash)
  local h = redis_hash or "r1"
  return { id = id, label = id, key = "k:{bg" .. shard .. "}:" .. id, shard = shard, scope = "cluster",
           limit = 10, fallback_limit = 1, redis_hash = h, redis = { h = h } }
end
-- send(conf, lane, calls) is recorded; answer(call) or a batch error decides the result.
local function rig(list, answer, keep)
  if not keep then d:flush_all(); d:flush_expired(); now = 100 end
  local r = { sent = {}, jobs = {}, open = {}, max_open = 0 }
  for _, p in ipairs(list) do
    for k, v in pairs({ ["in"] = 0, wait = 0, rej = 0, busy_ms = 0, busy_n = 0, seq = 0, since = 100, dirty = 1, lease = 0, ok_at = 0 }) do d:set(p.id .. ":" .. k, v) end
  end
  r.s = sync.new({ dict = d, worker = worker(1, nil, nil, list), alive = function() return true end, node_id = "node-1", clock = function() return now end, list = function() return list end,
    spawn = function(fn) r.jobs[#r.jobs + 1] = fn end,
    send = function(conf, lane, calls)
      local shard = calls[1].key:match("{bg(%d+)}")
      r.sent[#r.sent + 1] = { lane = lane, shard = tonumber(shard), n = #calls, conf = conf, calls = calls }
      return answer(shard, calls)
    end })
  function r.run() local j = r.jobs; r.jobs = {}; for _, f in ipairs(j) do f() end end
  return r
end
local function ok_all(_, calls)
  local out = {}
  for i, c in ipairs(calls) do out[i] = { ok = { 1, tostring(c.args[7]), "3", 1, 0 } } end
  return out
end
local function total(sent) local n = 0; for _, s in ipairs(sent) do n = n + s.n end; return n end

it("arguments follow the script contract", function()
  local r = rig({ pool("a", 2) }, ok_all); r.s:tick(); r.run()
  eq(r.sent[1].calls[1].key, "k:{bg2}:a"); eq(r.sent[1].calls[1].args, { "node-1", 10, 1, 0, 0, 0, 1 }); eq(d:get("a:lease"), 3)
end)
it("a clean pool is sent every 0.5 s, a dirty one after 0.1 s", function()
  local r = rig({ pool("a", 0) }, ok_all); r.s:tick(); r.run(); eq(#r.sent, 1)
  now = 100.4; r.s:tick(); r.run(); eq(#r.sent, 1)
  d:set("a:dirty", 1); r.s:tick(); r.run(); eq(#r.sent, 2)
  now = 100.45; d:set("a:dirty", 1); r.s:tick(); r.run(); eq(#r.sent, 2)
  now = 100.95; d:delete("a:dirty"); r.s:tick(); r.run(); eq(#r.sent, 3)
end)
it("at most 64 pools a batch and one batch in flight for a shard", function()
  local l = {}; for i = 1, 130 do l[i] = pool("p" .. i, 5) end
  local r = rig(l, ok_all); r.s:tick(); eq(#r.jobs, 1); r.s:tick(); eq(#r.jobs, 1)
  r.run(); for _, s in ipairs(r.sent) do eq(s.n <= 64, true) end
  now = 100.1; r.s:tick(); r.run(); now = 100.2; r.s:tick(); r.run(); eq(total(r.sent), 130)
end)
it("four lanes for one Redis, lanes are not shared with another Redis", function()
  local l = {}; for i = 0, 15 do l[#l + 1] = pool("a" .. i, i, "r1"); l[#l + 1] = pool("b" .. i, i, "r2") end
  local r = rig(l, ok_all); r.s:tick(); eq(#r.jobs, 8); r.run(); eq(total(r.sent), 32)
end)
it("a failing shard moves to the probe lane, healthy shards go on, leases stay", function()
  local bad = true
  local r = rig({ pool("a", 1), pool("b", 2) }, function(shard, calls) if bad and shard == "1" then return nil, "timeout" end return ok_all(shard, calls) end)
  d:set("a:lease", 4); d:set("a:ok_at", 99)
  r.s:tick(); r.run(); eq(d:get("a:lease"), 4); eq(d:get("a:failed"), nil); eq(d:get("b:lease"), 3)
  r.sent = {}; now = 101; r.s:tick(); r.run()
  for _, s in ipairs(r.sent) do eq(s.lane, s.shard == 1 and "probe" or s.lane); if s.shard == 2 then eq(s.lane ~= "probe", true) end end
  eq(total(r.sent), 2)
  bad = false; r.sent = {}; now = 102; r.s:tick(); r.run(); eq(d:get("a:lease"), 3)
  r.sent = {}; now = 103; r.s:tick(); r.run(); for _, s in ipairs(r.sent) do eq(s.lane ~= "probe", true) end
end)
it("a pool that never synced is marked failed", function()
  local r = rig({ pool("a", 1) }, function() return nil, "timeout" end); r.s:tick(); r.run(); eq(d:get("a:failed") ~= nil, true); eq(d:get("a:lease"), 0)
end)
it("only one probe at a time, taking turns", function()
  local r = rig({ pool("a", 1), pool("b", 2), pool("c", 3) }, function() return nil, "timeout" end)
  r.s:tick(); r.run(); r.sent = {}
  local seen = {}
  for i = 1, 3 do now = 101 + i; r.s:tick(); eq(#r.jobs <= 1, true); r.run() end
  for _, s in ipairs(r.sent) do seen[s.shard] = true end
  eq(seen, { [1] = true, [2] = true, [3] = true })
end)
it("one bad command does not spoil the others in its batch", function()
  local r = rig({ pool("a", 1), pool("b", 1) }, function(_, calls)
    local o = ok_all(_, calls); for i, c in ipairs(calls) do if c.key:match(":a$") then o[i] = { err = "WRONGTYPE" } end end; return o end)
  r.s:tick(); r.run(); eq(d:get("a:lease"), 0); eq(d:get("a:failed") ~= nil, true); eq(d:get("b:lease"), 3)
end)
it("a thrown error in send does not leave the shard busy forever", function()
  local boom = true
  local r = rig({ pool("a", 1) }, function(s, c) if boom then error("boom") end return ok_all(s, c) end)
  r.s:tick(); r.run(); boom = false; now = 102; r.s:tick(); r.run(); eq(d:get("a:lease"), 3)
end)
it("node scope pools are never sent", function()
  local p = pool("a", 1); p.scope = "node"; p.redis = nil; p.redis_hash = nil
  local r = rig({ p }, ok_all); r.s:tick(); r.run(); eq(#r.sent, 0)
end)
it("only one owner at a time; the lock can be taken after release or 1 s of silence", function()
  d:flush_all(); local function o() return sync.new({ dict = d, worker = worker(1), alive = function() return true end, node_id = "n", clock = function() return now end, list = function() return {} end, spawn = function() end, send = function() end }) end
  local a, b = o(), o()
  eq(a:try_lock(), true); eq(b:try_lock(), false); eq(a:renew(), true); eq(b:renew(), false)
  b:unlock(); eq(b:try_lock(), false); a:unlock(); eq(b:try_lock(), true)
  ngx.sleep(1.1); eq(a:try_lock(), true); eq(b:renew(), false)
end)
it("more than 64 always dirty pools in one shard all get their turn", function()
  local l = {}; for i = 1, 100 do l[i] = pool("p" .. i, 5) end
  local r = rig(l, ok_all); local seen = {}
  for i = 0, 3 do now = 100 + i * 0.1; for _, p in ipairs(l) do d:set(p.id .. ":dirty", 1) end; r.s:tick(); r.run() end
  for _, s in ipairs(r.sent) do for _, c in ipairs(s.calls) do seen[c.key] = true end end
  local n = 0; for _ in pairs(seen) do n = n + 1 end; eq(n, 100)
end)
it("a clock that steps back does not stop the reports", function()
  local r = rig({ pool("a", 0) }, ok_all); r.s:tick(); r.run(); now = 50; r.s:tick(); r.run(); eq(#r.sent, 2)
end)
it("an outage is logged once per shard, not at every try", function()
  local log, n, bad = ngx.log, 0, true
  local r = rig({ pool("a", 1) }, function(_, calls) if bad then return { { err = "WRONGTYPE" } } end return ok_all(_, calls) end)
  ngx.log = function(_, ...) n = n + 1; eq(table.concat({ ... }):find("WRONGTYPE", 1, true) ~= nil, true) end
  local ok, err = pcall(function()
    for i = 0, 3 do now = 100 + i; r.s:tick(); r.run() end; eq(n, 1)
    bad = false; now = 105; r.s:tick(); r.run(); bad = true; now = 106; r.s:tick(); r.run(); eq(n, 2)
  end)
  ngx.log = log; assert(ok, err)
end)
-- A worker whose batches stay in flight until step(shard) is called.
local gone = {}     -- pid -> true for a killed worker
local started = {}  -- pid -> start time of the process that has it now
local function lives(pid, start) return not gone[pid] and (not start or start == "" or not started[pid] or start == started[pid]) end
local function slow(list, answer, dict, pid, start)
  local w, open = { sent = {} }, {}
  w.s = sync.new({ dict = dict or d, worker = worker(pid or 1, nil, start, list), alive = lives, node_id = "node-1", clock = function() return now end, list = function() return list end,
    spawn = function(fn) assert(coroutine.resume(coroutine.create(fn))) end,
    send = function(_, lane, calls)
      local shard = tonumber(calls[1].key:match("{bg(%d+)}")); w.sent[#w.sent + 1] = shard
      assert(not open[shard], "two batches for shard " .. shard); open[shard] = coroutine.running()
      coroutine.yield()
      return answer(shard, calls)
    end })
  function w.step(shard) local c = open[shard]; open[shard] = nil; assert(coroutine.resume(c)) end
  return w
end
local function yes() return true end
it("the next owner leaves shards alone that still have a batch in flight", function()
  local l = { pool("a", 1), pool("b", 5), pool("c", 2) }; rig(l)  -- shards 1 and 5 share a lane
  local one, two = slow(l, ok_all), slow(l, ok_all, nil, 2)
  one.s:tick(); table.sort(one.sent); eq(#one.sent, 2); eq(one.sent[2] == 2 or one.sent[1] == 2, true)
  local mine = one.sent[1] == 2 and one.sent[2] or one.sent[1]; local other = mine == 1 and 5 or 1
  one.s:run(yes)  -- ends at once and gives up the lock; its batches are still in flight
  now = 101; two.s:tick(); eq(two.sent, { other }); two.step(other)
  one.step(mine); one.step(2); eq(#one.sent, 2)  -- the second shard of the lane was not sent any more
  now = 102; two.s:tick(); two.step(2); for _, s in ipairs({ 1, 5 }) do pcall(two.step, s) end; pcall(two.step, 1)
  table.sort(two.sent); eq(#two.sent, 4)
end)
it("a lane that moved on does not end the note of a probe", function()
  local l = { pool("a", 1), pool("b", 5) }; rig(l); d:set("b:seq", 0)
  local fail = true
  local one = slow(l, function(shard, calls) if fail then return nil, "timeout" end return ok_all(shard, calls) end)
  one.s:tick(); local first = one.sent[1]; one.step(first); local second = one.sent[2]  -- first is bad now, second in flight
  now = 101; one.s:tick(); eq(one.sent, { first, second, first })                       -- the probe
  one.s:run(yes); fail = false; one.step(second)
  local two = slow(l, ok_all, nil, 2); now = 102; two.s:tick(); eq(two.sent, { second })
  one.step(first); two.step(second); now = 103; two.s:tick(); eq(two.sent[2] == first or two.sent[3] == first or two.sent[2] == second, true)
end)
it("a worker that stands still, for however long, keeps its shard until its batch is done", function()
  local l = { pool("a", 1) }; rig(l); local one, two = slow(l, ok_all), slow(l, ok_all, nil, 2)
  eq(one.s:try_lock(), true); one.s:tick(); eq(one.sent, { 1 })
  ngx.sleep(2.2)                                    -- no step of its loop, no mark at a handover: the lock is gone
  now = 103; eq(two.s:try_lock(), true); two.s:tick(); eq(two.sent, {})
  one.step(1); now = 104; two.s:tick(); eq(two.sent, { 1 })
end)
it("the note of a killed worker does not stop its shard", function()
  local l = { pool("a", 1) }; rig(l); local one, two = slow(l, ok_all), slow(l, ok_all, nil, 2)
  one.s:tick(); now = 101; two.s:tick(); eq(two.sent, {})
  gone[1] = true; two.s:tick(); gone[1] = nil; eq(two.sent, { 1 })
  one.step(1); eq(one.s.worker:others_send("r1", 1, lives), true)  -- one ends its own note only
  two.step(1); eq(one.s.worker:others_send("r1", 1, lives), false)
end)
it("a new worker with the pid of a killed one does not wait for it", function()
  local l = { pool("a", 1) }; rig(l); local one, two = slow(l, ok_all, nil, 7), slow(l, ok_all, nil, 7)
  one.s:tick(); now = 101; two.s:tick(); eq(two.sent, { 1 })
end)
it("a shard taken by another worker after the plan was made is skipped, not failed", function()
  local l = { pool("a", 1), pool("b", 5) }; rig(l); local one, two = slow(l, ok_all), slow(l, ok_all, nil, 2)
  one.s:tick(); local first = one.sent[1]; local other = first == 1 and 5 or 1
  now = 101; two.s:tick(); eq(two.sent, { other })
  one.step(first); eq(#one.sent, 1); eq(next(one.s.busy), nil); eq(one.s.bad.r1, nil); two.step(other)
end)
it("a batch in flight holds up its own shard on its own Redis, nothing else", function()
  local l = { pool("a", 1) }; rig(l); local one = slow(l, ok_all)
  one.s:tick(); eq(one.sent, { 1 })
  l[2] = pool("b", 2); l[3] = pool("c", 1, "r2"); rig({ l[2], l[3] }, nil, true)
  local two = slow(l, ok_all, nil, 2); now = 103; two.s:tick()
  table.sort(two.sent); eq(two.sent, { 1, 2 }); eq(d:get("a:seq"), 1); eq(d:get("c:seq"), 1)
  one.step(1); two.step(1); two.step(2); l[3] = nil; now = 104; two.s:tick(); eq(d:get("a:seq"), 2)
  two.step(1); two.step(2)
end)
it("the same shard of two Redis goes at the same time, and each keeps others away until it is done", function()
  d:flush_all(); local both = { { "r1", 1 }, { "r2", 1 } }; local a, b = worker(1, nil, nil, both), worker(2, nil, nil, both)
  local function off(h) return b:others_send(h, 1, lives) end
  eq(a:begin_batch("r1", 1) and a:begin_batch("r2", 1), true)
  eq(off("r1"), true); eq(off("r2"), true); eq(b:others_send("r1", 2, lives), false)
  a:end_batch("r1", 1); eq(off("r1"), false); eq(off("r2"), true); eq(a:others_send("r2", 1, lives), false)
  a:end_batch("r2", 1); eq(off("r2"), false)
end)
it("batches to any number of Redis hold up nothing else on their shard", function()
  d:flush_all(); local l = {}; for n = 1, 40 do l[n] = { ("%040x"):format(n), 1 } end
  local a, b = worker(1, nil, nil, l), worker(2, nil, nil, l)
  local function off(n) return b:others_send(l[n][1], 1, lives) end
  for n = 1, 30 do eq(a:begin_batch(l[n][1], 1), true); eq(off(n), true); eq(off(n + 1), false) end
  for n = 31, 40 do eq(off(n), false) end
  a:end_batch(l[7][1], 1); eq(off(7), false); eq(off(6), true); eq(off(8), true)
end)
it("a worker in the place of a dead one does not take over its notes", function()
  d:flush_all(); local l = { { "r1", 1 } }; local a, b = worker(1, nil, nil, l), worker(2, nil, nil, l)
  a:begin_batch("r1", 1); b:reclaim(function(pid) return pid ~= 1 end)
  local c = worker(3, nil, nil, l); eq(c.place, a.place); eq(b:others_send("r1", 1, lives), false)
end)
it("nor when it serves other shards only, so that it never clears them", function()
  d:flush_all(); local l = { { "r1", 1 } }; local a, b = worker(1, nil, nil, l), worker(2, nil, nil, l)
  a:begin_batch("r1", 1); b:reclaim(function(pid) return pid ~= 1 end)
  local c = worker(3, nil, nil, { { "r2", 1 } }); eq(c.place, a.place); eq(b:others_send("r1", 1, lives), false)
  c:begin_batch("r2", 1); eq(b:others_send("r2", 1, lives), true)
end)
it("a full dict still takes the note of a batch", function()
  local small = ngx.shared.small; small:flush_all(); small:flush_expired()
  local h1, h2 = ("1"):rep(40), ("2"):rep(40); local l = { { h1, 1 }, { h2, 1 } }
  local a, b = worker(1, small, nil, l), worker(2, small, nil, l); eq(b.registered, true)
  for n = 200, 1, -1 do local i = 0; while small:safe_add("x" .. n .. "." .. i, ("x"):rep(n)) do i = i + 1 end end
  eq(small:safe_add("y", "x"), false)
  local keys = #small:get_keys(0)
  eq(a:begin_batch(h1, 1), true); eq(b:others_send(h1, 1, lives), true); eq(b:others_send(h2, 1, lives), false)
  eq(a:begin_batch(h2, 1), true); eq(b:others_send(h2, 1, lives), true)
  a:end_batch(h1, 1); a:end_batch(h2, 1); eq(b:others_send(h1, 1, lives), false)
  local ok = a:ensure("new", ("3"):rep(40), 1); eq(ok, nil)  -- no room for the note: no such pool
  eq(#small:get_keys(0), keys); small:flush_all(); small:flush_expired()
end)
it("of two workers that take a shard at the same moment at most one sends, and nothing is left behind", function()
  for _, before in ipairs({ true, false }) do       -- two ticks just before or just after the note of one
    local l = { pool("a", 1) }; rig(l); local two, on = slow(l, ok_all, nil, 2), true
    local one = slow(l, ok_all)
    one.s.worker.d = setmetatable({}, { __index = function(_, k) return function(_, key, v, ...)
      local hit = on and k == "replace" and key:find("^out:") and v ~= 0
      if hit then on = false; if before then two.s:tick() end end
      local a, b = d[k](d, key, v, ...)
      if hit and not before then two.s:tick() end
      return a, b end end })
    one.s:tick(); eq(one.sent, before and {} or { 1 }); eq(two.sent, before and { 1 } or {}); eq(one.s.bad.r1, nil)
    if before then two.step(1) else one.step(1) end
    now = 101; two.s:tick(); eq(#two.sent, before and 2 or 1); two.step(1)
  end
end)
it("a worker without a note for a shard does not send", function()
  local l = { pool("a", 1) }; rig(l); local one = slow({}, ok_all); one.s.list = function() return l end
  one.s:tick(); eq(one.sent, {}); eq(one.s.bad.r1, nil); eq(next(one.s.flying), nil)
end)
it("one batch in flight for a shard, the others go on", function()
  local l = { pool("a", 1), pool("b", 2) }; rig(l); local one = slow(l, ok_all)
  one.s:tick(); eq(#one.sent, 2); now = 101; one.s:tick(); eq(#one.sent, 2)
  one.step(2); one.s:tick(); eq(one.sent[3], 2); one.step(2); one.step(1); eq(next(one.s.busy), nil)
end)
it("the note of a worker whose pid went to another process does not stop its shard", function()
  local l = { pool("a", 1) }; rig(l); local one, two = slow(l, ok_all, nil, 7, "500"), slow(l, ok_all, nil, 2, "600")
  started[7] = "500"; one.s:tick(); now = 101; two.s:tick(); eq(two.sent, {})
  started[7] = "900"; two.s:tick(); started[7] = nil; eq(two.sent, { 1 })
end)
it("a worker that is not in the worker list does not take the lock", function()
  d:flush_all(); local s = sync.new({ dict = d, worker = slots.new(d, "x", 1, function() return now end), alive = lives, node_id = "n",
    clock = function() return now end, list = function() return {} end, spawn = function() end, send = function() end })
  eq(s:try_lock(), false)
end)
it("every note is back to 0 when nothing is in flight, also after an error", function()
  local l = { pool("a", 1), pool("b", 2) }; rig(l); local w = slow(l, function(s, c) if s == 1 then error("boom") end return ok_all(s, c) end)
  w.s:tick(); local m = w.s.worker.mark; eq(d:get("out:2:r1:1"), m); eq(d:get("out:2:r1:2"), m); w.step(1); w.step(2)
  eq(d:get("out:2:r1:1"), 0); eq(d:get("out:2:r1:2"), 0)
end)
T.done()
