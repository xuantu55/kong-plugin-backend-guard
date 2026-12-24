local T = require "t"
local metrics = require "kong.plugins.backend-guard.metrics"
local it, eq = T.it, T.eq
local d = ngx.shared.guard
local function fake()
  local p = { reg = {}, val = {} }
  local function make(kind) return function(_, name, _, labels)
    if p.reg[name] then error("registered twice " .. name) end
    p.reg[name] = kind .. ":" .. table.concat(labels or {}, ",")
    local function key(l) return name .. "/" .. table.concat(l or {}, ",") end
    return { set = function(_, v, l) p.val[key(l)] = v end, inc = function(_, v, l) p.val[key(l)] = (p.val[key(l)] or 0) + v end,
             observe = function(_, v, l) p.val[key(l)] = v end, del = function(_, l) p.val[key(l)] = nil end } end end
  p.gauge, p.counter, p.histogram = make("gauge"), make("counter"), make("histogram")
  return p
end
local pool = { id = "P", label = "g", scope = "cluster", limit = 10, fallback_limit = 1, conflict = true }
local function seed() d:flush_all(); for k, v in pairs({ ["in"] = 3, wait = 1, over = 0, rejected = 5, would_reject = 0, aborted = 0, reclaimed = 0, recovery = 1, lease = 4, nodes = 2, ok_at = 98, since = 90 }) do d:set("P:" .. k, v) end end

it("names, kinds and the only label", function()
  seed(); local p = fake(); local m = metrics.new(d, "backend_guard", function() return p end); m:push({ pool }, 100)
  for _, n in ipairs({ "inflight", "waiting", "over_inflight", "lease", "nodes", "sync_age_seconds", "never_synced", "config_conflict" }) do eq(p.reg["backend_guard_" .. n], "gauge:pool", n) end
  for _, n in ipairs({ "rejected_total", "would_reject_total", "aborted_total", "reclaimed_total", "recovery_windows_total" }) do eq(p.reg["backend_guard_" .. n], "counter:pool", n) end
  eq(p.reg.backend_guard_dict_free_bytes, "gauge:"); eq(p.reg.backend_guard_sync_batch_seconds, "histogram:")
  eq(p.val["backend_guard_inflight/g"], 3); eq(p.val["backend_guard_sync_age_seconds/g"], 2); eq(p.val["backend_guard_never_synced/g"], 0); eq(p.val["backend_guard_config_conflict/g"], 1)
end)
it("counters push only what is new and nothing is counted twice by a second owner", function()
  seed(); local p = fake(); metrics.new(d, "backend_guard", function() return p end):push({ pool }, 100)
  eq(p.val["backend_guard_rejected_total/g"], 5); d:incr("P:rejected", 2)
  local q = fake(); metrics.new(d, "backend_guard", function() return q end):push({ pool }, 101); eq(q.val["backend_guard_rejected_total/g"], 2)
end)
it("no prometheus: no error and counters are kept", function()
  seed(); local m = metrics.new(d, "backend_guard", function() return nil end); m:push({ pool }, 100); eq(d:get("P:rejected"), 5)
end)
it("a pool that left the config loses its gauges", function()
  seed(); local p = fake(); local m = metrics.new(d, "backend_guard", function() return p end); m:push({ pool }, 100); m:push({}, 101); eq(p.val["backend_guard_inflight/g"], nil)
end)
it("never synced", function()
  seed(); d:delete("P:ok_at"); d:delete("P:lease"); local p = fake(); metrics.new(d, "backend_guard", function() return p end):push({ pool }, 100)
  eq(p.val["backend_guard_never_synced/g"], 1); eq(p.val["backend_guard_sync_age_seconds/g"], 10); eq(p.val["backend_guard_lease/g"], 0)
end)
it("a failed start of prometheus is tried again", function()
  seed(); local p, up = fake(), false
  local m = metrics.new(d, "backend_guard", function() if not up then error("not ready") end return p end)
  m:push({ pool }, 100); up = true; m:push({ pool }, 101); eq(p.val["backend_guard_rejected_total/g"], 5)
end)
it("register alone is enough for a worker that never owns the lock", function()
  local p = fake(); metrics.new(d, "backend_guard", function() return p end):register(); eq(p.reg.backend_guard_lease, "gauge:pool")
end)
T.done()
