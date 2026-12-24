-- kong.plugins.backend-guard.redis against real Sentinels. usage: sentinel_spec.lua <sentinel> <sentinel> <sentinel> <dead host>
-- The last cases fail over the primary, so order matters.
local T = require "t"
local R = require "resty.redis"
local redis = require "kong.plugins.backend-guard.redis"
local it, eq = T.it, T.eq
local s1, s2, s3, dead = unpack(arg)
local SRC = "local n = redis.call('INCR', KEYS[1]) return {n, ARGV[1]}"
local SHA = require("resty.string").to_hex(ngx.sha1_bin(SRC))
local function conf(o)
  local c = { mode = "sentinel", sentinel_master = "main", sentinel_password = "sentinel-only", password = "test-only", port = 6379, database = 0,
    sentinel_nodes = { { host = s1, port = 26379 }, { host = s2, port = 26379 }, { host = s3, port = 26379 } }, timeout = 300, ssl = false, key_prefix = "k" }
  for k, v in pairs(o or {}) do c[k] = v end
  return c
end
local function cli(host, port, pass) local r = R:new(); r:set_timeouts(500, 500, 500); assert(r:connect(host, port)); assert(r:auth(pass)); return r end
local function primary() local r = cli(s2, 26379, "sentinel-only"); local a = assert(r:sentinel("get-master-addr-by-name", "main")); r:close(); return a[1] end
local function calls(tag, n) local c = {}; for i = 1, n do c[i] = { key = "k:{bg1}:" .. tag .. i, args = { "v" .. i } } end; return c end
local function send(c, tag, n) return redis.pipeline_eval(c, SRC, SHA, calls(tag, n or 1), 1) end
-- the whole batch failed, or its first command
local function failure(r, err) if not r then return err end return r[1].err end
local function took(fn) ngx.update_time(); local t = ngx.now(); fn(); ngx.update_time(); return ngx.now() - t end
-- Runs fn while every new client goes through change(client).
local function patched(change, fn)
  local new = R.new
  R.new = function(...) local r, err = new(...); if r then change(r) end; return r, err end
  local ok, err = pcall(fn); R.new = new
  if not ok then error(err, 0) end
end
-- Sends until a batch works again; returns the seconds it took.
local function recover(c, tag)
  local err
  local t = took(function()
    for _ = 1, 200 do err = failure(send(c, tag)); if not err then return end; ngx.sleep(0.1) end
  end)
  eq(err, nil); return t
end

it("commands run on the primary exactly once, in order", function()
  local r = assert(send(conf(), "a", 20)); eq(#r, 20); for i = 1, 20 do eq(r[i].ok, { 1, "v" .. i }) end
  eq(assert(send(conf(), "a", 20))[7].ok, { 2, "v7" })
  local p = cli(primary(), 6379, "test-only"); eq(p:get("k:{bg1}:a7"), "2")
end)
it("database is selected", function()
  eq(failure(send(conf({ database = 3 }), "db")), nil)
  local p = cli(primary(), 6379, "test-only"); eq(p:exists("k:{bg1}:db1"), 0); p:select(3); eq(p:exists("k:{bg1}:db1"), 1)
end)
it("a dead first sentinel costs one timeout, once", function()
  local c = conf({ sentinel_nodes = { { host = dead, port = 26379 }, { host = s1, port = 26379 } } })
  eq(failure(send(c, "dead")), nil)
  eq(took(function() eq(failure(send(c, "dead")), nil) end) < 0.2, true)
end)
it("no sentinel answers: an error, not an exception", function()
  local r, err = send(conf({ sentinel_nodes = { { host = dead, port = 26379 } } }), "x"); eq(r, nil); eq(err:find("sentinel", 1, true) ~= nil, true)
end)
it("unknown master name is named in the error", function()
  local r, err = send(conf({ sentinel_master = "other" }), "x"); eq(r, nil); eq(err:find("other", 1, true) ~= nil, true)
end)
it("wrong or missing passwords are errors that do not show the password", function()
  for _, o in ipairs({ { sentinel_password = "wrong-pw" }, { sentinel_password = ngx.null }, { password = "wrong-pw" }, { password = ngx.null } }) do
    local err = failure(send(conf(o), "x")); eq(type(err), "string"); eq(err:find("wrong-pw", 1, true), nil); eq(err:find("sentinel-only", 1, true), nil)
  end
end)
it("ngx.null, as Kong passes for unset fields, means not set", function()
  local n = ngx.null; eq(failure(send(conf({ host = n, cluster_nodes = n, username = n, sentinel_username = n, server_name = n }), "nul")), nil)
end)
it("a sentinel that still names a replica: nothing runs there", function()
  local s = cli(s1, 26379, "sentinel-only"); local rep = assert(s:sentinel("replicas", "main"))[1]; local ip; for i = 1, #rep, 2 do if rep[i] == "ip" then ip = rep[i + 1] end end
  local ran = false
  patched(function(r)
    r.sentinel = function() return { ip, "6379" } end
    local e = r.evalsha; r.evalsha = function(...) ran = true; return e(...) end
  end, function() eq(type(failure(send(conf({ timeout = 301 }), "rep"))), "string") end)
  eq(ran, false); eq(failure(send(conf({ timeout = 301 }), "rep")), nil)
end)
it("a known primary is used on while no sentinel answers", function()
  local c = conf({ timeout = 302 }); eq(failure(send(c, "alone")), nil); ngx.sleep(5.2)
  patched(function(r) local connect = r.connect; r.connect = function(self, h, p, o) if p == 26379 then return nil, "refused" end return connect(self, h, p, o) end end,
    function() eq(failure(send(c, "alone")), nil) end)
end)
it("slow sentinels: the search ends after 2 s", function()
  local c = conf({ timeout = 1000, sentinel_username = "slow" })
  patched(function(r)
    local t = 0
    r.set_timeouts = function(_, a) t = a / 1000 end
    r.connect = function() ngx.sleep(math.min(0.9, t)); return t > 0.9 and 1 or nil, "timeout" end
    r.get_reused_times = function() return 0 end
    r.auth = function() ngx.sleep(t); return nil, "timeout" end
  end, function() eq(took(function() eq(type(failure(send(c, "slow"))), "string") end) < 2.3, true) end)
end)
it("a sentinel that sends its answer in small pieces: the search ends after 2 s too", function()
  patched(function(r) r.sentinel = function() ngx.sleep(3); return nil, "closed" end end,
    function() eq(took(function() eq(type(failure(send(conf({ timeout = 306 }), "drip"))), "string") end) < 2.3, true) end)
end)
it("without sentinels a primary that works again is not looked up for every batch", function()
  local c, down, asked = conf({ timeout = 307 }), true, 0; eq(failure(send(c, "calm")), nil)
  patched(function(r) local connect = r.connect; r.connect = function(self, h, p, o)
    if p == 26379 then asked = asked + 1; return nil, "refused" end
    if down then return nil, "refused" end return connect(self, h, p, o) end end,
    function() eq(type(failure(send(c, "calm"))), "string"); down = false; eq(failure(send(c, "calm")), nil); asked = 0; eq(failure(send(c, "calm")), nil); eq(asked, 0) end)
end)
it("a refusal that arrives after another lane has looked up the primary is not forgotten", function()
  local c, asked, slow, down = conf({ timeout = 308 }), 0, true, false; eq(failure(send(c, "sig")), nil)
  patched(function(r)
    local s, connect, commit = r.sentinel, r.connect, r.commit_pipeline
    r.sentinel = function(...) asked = asked + 1; return s(...) end
    r.connect = function(self, h, p, o) if down and p == 6379 then return nil, "refused" end return connect(self, h, p, o) end
    if slow then slow = false; r.commit_pipeline = function(...) commit(...); ngx.sleep(0.5); return { { false, "READONLY no" } } end end
  end, function()
    local a = ngx.thread.spawn(function() return failure(send(c, "sig")) end); ngx.sleep(0.1)
    down = true; eq(type(failure(send(c, "sig"))), "string"); down = false; eq(failure(send(c, "sig")), nil); eq(asked, 1)
    local _, err = ngx.thread.wait(a); eq(err, "READONLY no"); eq(failure(send(c, "sig")), nil); eq(asked, 2)
  end)
end)
it("a late answer does not replace a newer one", function()
  local c, now, n = conf({ timeout = 303 }), primary(), 0
  patched(function(r)
    r.sentinel = function() n = n + 1; if n == 1 then ngx.sleep(0.5); return { dead, "6379" } end return { now, "6379" } end
  end, function()
    local function lane(l) return ngx.thread.spawn(function() return failure(redis.pipeline_eval(c, SRC, SHA, calls("late" .. l, 1), l)) end) end
    local a = lane(1); ngx.sleep(0.1); local b = lane(2)
    local _, y = ngx.thread.wait(b); local _, x = ngx.thread.wait(a); eq(y, nil); eq(x, nil)
    eq(failure(send(c, "late")), nil); eq(n, 2)
  end)
end)
it("the known primary is tried again after a failure, even while no sentinel answers", function()
  local c, down = conf({ timeout = 304 }), true; eq(failure(send(c, "back")), nil)
  patched(function(r) local connect = r.connect; r.connect = function(self, h, p, o) if p == 26379 or down then return nil, "refused" end return connect(self, h, p, o) end end,
    function() eq(type(failure(send(c, "back"))), "string"); down = false; eq(failure(send(c, "back")), nil) end)
end)
it("a primary without enough replicas refuses writes: the next batch asks the sentinels", function()
  local c, asked = conf({ timeout = 305 }), 0; eq(failure(send(c, "few")), nil)
  local p = cli(primary(), 6379, "test-only"); assert(p:config("set", "min-replicas-to-write", 5))
  local err = failure(send(c, "few")); assert(p:config("set", "min-replicas-to-write", 0)); eq(err:find("NOREPLICAS", 1, true) ~= nil, true)
  patched(function(r) local s = r.sentinel; r.sentinel = function(...) asked = asked + 1; return s(...) end end, function() eq(failure(send(c, "few")), nil) end)
  eq(asked, 1)
end)
it("the order of the sentinels does not matter: both orders share the known primary", function()
  local c, asked = conf({ timeout = 309 }), 0; eq(failure(send(c, "order")), nil)
  local n = c.sentinel_nodes; local d = conf({ timeout = 309, sentinel_nodes = { n[3], n[1], n[2] } })
  patched(function(r) local s = r.sentinel; r.sentinel = function(...) asked = asked + 1; return s(...) end end, function() eq(failure(send(d, "order")), nil) end)
  eq(asked, 0); eq(c.sentinel_nodes[1].host, s1, "the config is not changed"); eq(d.sentinel_nodes[1].host, s3)
end)
it("a sentinel that hangs is not asked first again by a config with another order", function()
  local a, b = { host = s1, port = 26379 }, { host = s2, port = 26379 }
  patched(function(r) local connect = r.connect; r.connect = function(self, h, p, o) if h == s1 then ngx.sleep(3); return nil, "timeout" end return connect(self, h, p, o) end end, function()
    send(conf({ timeout = 311, sentinel_nodes = { a, b } }), "hang")
    eq(failure(send(conf({ timeout = 311, sentinel_nodes = { b, a } }), "hang")), nil)
  end)
end)
it("any failed command makes the next batch ask the sentinels, here a full Redis", function()
  local c, asked = conf({ timeout = 310 }), 0; eq(failure(send(c, "oom")), nil)
  local p = cli(primary(), 6379, "test-only"); assert(p:config("set", "maxmemory", 1))
  local err = failure(send(c, "oom")); assert(p:config("set", "maxmemory", 0)); eq(err:find("OOM", 1, true) ~= nil, true)
  patched(function(r) local s = r.sentinel; r.sentinel = function(...) asked = asked + 1; return s(...) end end, function() eq(failure(send(c, "oom")), nil) end)
  eq(asked, 1)
end)
it("planned failover: batches move to the new primary", function()
  local c, old = conf(), primary(); eq(failure(send(c, "plan")), nil)
  local s = cli(s2, 26379, "sentinel-only"); assert(s:sentinel("failover", "main"))
  for _ = 1, 150 do if primary() ~= old then break end; ngx.sleep(0.1) end
  local now = primary(); eq(now ~= old, true, "failover happened")
  local t = recover(c, "plan"); ngx.sleep(5.2); eq(failure(send(c, "moved")), nil)
  local p = cli(now, 6379, "test-only"); eq(p:get("k:{bg1}:moved1"), "1"); print(("     works again after %.1f s"):format(t))
end)
it("crash of the primary: batches work again on another one", function()
  ngx.sleep(6)  -- the replicas follow the new primary, and Sentinel allows the next failover
  local c, old = conf(), primary(); eq(failure(send(c, "crash")), nil)
  cli(old, 6379, "test-only"):shutdown("nosave")
  eq(type(failure(send(c, "crash"))), "string")
  local t = recover(c, "crash"); eq(t < 20, true)
  -- The batch may have asked another sentinel: the one that primary() asks can learn of the failover a little later.
  for _ = 1, 100 do if primary() ~= old then break end; ngx.sleep(0.1) end
  eq(primary() ~= old, true, "failover happened"); print(("     works again after %.1f s"):format(t))
end)
T.done()
