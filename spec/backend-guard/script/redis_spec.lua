-- kong.plugins.backend-guard.redis against real servers. usage: redis_spec.lua <standalone> <password-protected> <cluster seed> <dead host>
local T = require "t"
local redis = require "kong.plugins.backend-guard.redis"
local it, eq = T.it, T.eq
local plain, locked, seed, dead = unpack(arg)
-- INCR shows how many times each command really ran.
local SRC = "local n = redis.call('INCR', KEYS[1]) return {n, ARGV[1]}"
local SHA = require("resty.string").to_hex(ngx.sha1_bin(SRC))
local function conf(o) local c = { mode = "standalone", host = plain, port = 6379, database = 0, timeout = 300, ssl = false, key_prefix = "k" }; for k, v in pairs(o or {}) do c[k] = v end; return c end
local function cluster() return { mode = "cluster", cluster_nodes = { { host = seed, port = 6379 } }, timeout = 300, ssl = false, key_prefix = "k" } end
local function cli(host) local r = require("resty.redis"):new(); r:set_timeouts(500, 500, 500); assert(r:connect(host, 6379)); return r end
local function calls(tag, n) local c = {}; for i = 1, n do c[i] = { key = "k:{bg1}:" .. tag .. i, args = { "v" .. i } } end; return c end

for name, c in pairs({ standalone = conf(), cluster = cluster() }) do
  it(name .. ": NOSCRIPT is loaded and every command runs exactly once, in order", function()
    local r = assert(redis.pipeline_eval(c, SRC, SHA, calls(name, 20), 1)); eq(#r, 20)
    for i = 1, 20 do eq(r[i].ok, { 1, "v" .. i }) end
    r = assert(redis.pipeline_eval(c, SRC, SHA, calls(name, 20), 1)); eq(r[7].ok, { 2, "v7" })
  end)
  it(name .. ": one bad key fails alone", function()
    local k = calls(name .. "bad", 3); assert(redis.pipeline_eval(c, "return redis.call('LPUSH', KEYS[1], 1)", "0000000000000000000000000000000000000000", { k[2] }, 1))
    local r = assert(redis.pipeline_eval(c, SRC, SHA, k, 1)); eq(r[1].ok[1], 1); eq(r[2].err:find("WRONGTYPE", 1, true) ~= nil, true); eq(r[3].ok[1], 1)
  end)
  it(name .. ": two lanes at once do not mix their replies", function()
    local function lane(l) return ngx.thread.spawn(function() return assert(redis.pipeline_eval(c, SRC, SHA, calls(name .. "lane" .. l .. "-", 64), l)) end) end
    local a, b = lane(1), lane(2); local _, x = ngx.thread.wait(a); local _, y = ngx.thread.wait(b); eq(#x, 64); eq(#y, 64); eq(x[64].ok, { 1, "v64" }); eq(y[64].ok, { 1, "v64" })
  end)
end
it("database is selected", function()
  assert(redis.pipeline_eval(conf({ database = 3 }), SRC, SHA, { { key = "dbkey", args = { "x" } } }, 1))
  local r = cli(plain); eq(r:exists("dbkey"), 0); r:select(3); eq(r:exists("dbkey"), 1)
end)
it("password: right works, wrong and missing return an error", function()
  local one = { { key = "a", args = { "x" } } }
  eq(redis.pipeline_eval(conf({ host = locked, password = "test-only" }), SRC, SHA, one, 1)[1].ok[1], 1)
  for _, p in ipairs({ "wrong", false }) do
    local r, err = redis.pipeline_eval(conf({ host = locked, password = p or nil }), SRC, SHA, one, 1)
    eq(r == nil or r[1].err ~= nil, true, "result"); eq((err or r[1].err) ~= nil, true)
  end
end)
it("a dead host is an error within the timeout, not an exception", function()
  ngx.update_time(); local t = ngx.now(); local r, err = redis.pipeline_eval(conf({ host = dead }), SRC, SHA, { { key = "a", args = { "x" } } }, 1)
  ngx.update_time(); eq(r, nil); eq(type(err), "string"); eq(ngx.now() - t < 1, true)
end)
it("ngx.null, as Kong passes for unset fields, means not set", function()
  local n = ngx.null; local one = { { key = "{bg1}nul", args = { "x" } } }
  local r, err = redis.pipeline_eval(conf({ username = n, password = n, server_name = n, cluster_nodes = n }), SRC, SHA, one, 1); eq(err, nil); eq(r[1].ok[2], "x")
  local c = cluster(); c.host, c.username, c.password, c.server_name, c.database = n, n, n, n, n
  r, err = redis.pipeline_eval(c, SRC, SHA, one, 1); eq(err, nil); eq(r[1].ok[2], "x")
end)
-- Two bad first nodes: one that drops packets, one that answers but is no healthy cluster member.
it("cluster: a dead first node does not stop a refresh of the slots", function()
  local rc = require "resty.rediscluster"; local new, inst = rc.new, nil
  rc.new = function(...) local c, err = new(...); inst = c; return c, err end
  local c = cluster(); c.timeout = 500; c.cluster_nodes = { { host = dead, port = 6379 }, { host = dead, port = 6380 }, { host = seed, port = 6379 } }
  local r, err = redis.pipeline_eval(c, SRC, SHA, calls("dead", 1), 1); rc.new = new; eq(err, nil); eq(r[1].ok[1], 1)
  local _, bad = inst:refresh_slots(); eq(bad, nil)
end)
it("cluster: a first node that cannot serve is skipped at the next try", function()
  local c = cluster(); c.cluster_nodes = { { host = plain, port = 6379 }, { host = seed, port = 6379 } }
  redis.pipeline_eval(c, SRC, SHA, calls("sick", 1), 1)
  local r, err = redis.pipeline_eval(c, SRC, SHA, calls("sick", 1), 1); eq(err, nil); eq(r[1].ok[2], "v1")
end)
it("a failed EVAL round keeps the replies of the first round", function()
  local rc = require "resty.rediscluster"; local new, rounds = rc.new, 0
  rc.new = function() return { init_pipeline = function() end, evalsha = function() end, eval = function() end,
    commit_pipeline = function() rounds = rounds + 1; if rounds == 1 then return { { 1, "a" }, { false, "NOSCRIPT no" } } end return nil, "timeout" end } end
  local c = cluster(); c.timeout = 301
  local r, err = redis.pipeline_eval(c, SRC, SHA, calls("half", 2), 1); rc.new = new
  eq(rounds, 2); eq(err, nil); eq(r, { { ok = { 1, "a" } }, { err = "timeout" } })
  eq(assert(redis.pipeline_eval(c, SRC, SHA, calls("half", 2), 1))[2].ok, { 1, "v2" })  -- the broken client is not used again
end)
T.done()
