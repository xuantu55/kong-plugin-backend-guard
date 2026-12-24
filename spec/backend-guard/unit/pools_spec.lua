local T = require "t"
local pools = require "kong.plugins.backend-guard.pools"
local it, eq = T.it, T.eq

local function redis(o)
  local r = { mode = "standalone", host = "r1", port = 6379, database = 0, key_prefix = "backend-guard", timeout = 500 }
  for k, v in pairs(o or {}) do r[k] = v end
  return r
end
local function conf(id, o)
  local c = { __plugin_id = id, limit = 10, limit_scope = "cluster", fallback_limit = 1, redis = redis() }
  for k, v in pairs(o or {}) do c[k] = v end
  return c
end

it("no config gives no pool", function()
  eq(pools.build(nil).list, {}); eq(pools.build({}).list, {})
end)
it("without group the pool is the plugin instance", function()
  local b = pools.build({ conf("a"), conf("b") })
  eq(#b.list, 2); eq(b.by_plugin.a.id, "p:a"); eq(b.by_plugin.a.label, "a"); eq(b.by_plugin.a.conflict, false)
end)
it("same group and same Redis is one pool, smallest numbers win and conflict is set", function()
  local b = pools.build({ conf("a", { group = "g", limit = 10, fallback_limit = 3 }),
                          conf("b", { group = "g", limit = 7, fallback_limit = 5 }) })
  eq(#b.list, 1)
  local p = b.by_plugin.a
  eq(p == b.by_plugin.b, true); eq(p.limit, 7); eq(p.fallback_limit, 3); eq(p.conflict, true); eq(p.label, "g")
end)
it("same group and same numbers has no conflict, even when hold or enforce differ", function()
  local b = pools.build({ conf("a", { group = "g", hold_timeout = 0 }), conf("b", { group = "g", hold_timeout = 1, enforce = false }) })
  eq(#b.list, 1); eq(b.list[1].conflict, false)
end)
it("same group on another Redis is another pool and both are in conflict with distinct labels", function()
  local b = pools.build({ conf("a", { group = "g" }), conf("b", { group = "g", redis = redis({ host = "r2" }) }) })
  local x, y = b.by_plugin.a, b.by_plugin.b
  eq(#b.list, 2); eq(x.id ~= y.id, true); eq(x.conflict and y.conflict, true); eq(x.label ~= y.label, true)
  eq(x.id:match("^g:g:%x%x%x%x%x%x%x%x$") ~= nil, true)
end)
it("order of cluster nodes does not change the pool id", function()
  local function c(id, nodes) return conf(id, { group = "g", redis = { mode = "cluster", cluster_nodes = nodes, key_prefix = "k", timeout = 500 } }) end
  local b = pools.build({ c("a", { { host = "x", port = 1 }, { host = "y", port = 2 } }), c("b", { { host = "y", port = 2 }, { host = "x", port = 1 } }) })
  eq(#b.list, 1); eq(b.list[1].conflict, false)
end)
it("the connection hash of a cluster config stays what earlier versions made: nodes share locks by it", function()
  local p = pools.build({ conf("a", { redis = { mode = "cluster", cluster_nodes = { { host = "x", port = 1 } }, key_prefix = "k", timeout = 500 } }) }).list[1]
  eq(p.redis_hash, require("resty.string").to_hex(ngx.sha1_bin("mode=cluster\0timeout=500\0key_prefix=k\0n:x:1")))
end)
it("sentinel: master, nodes and database make the pool, their order and the passwords do not", function()
  local function c(o)
    local r = { mode = "sentinel", sentinel_master = "m", sentinel_nodes = { { host = "x", port = 1 }, { host = "y", port = 2 } }, database = 0, key_prefix = "k", timeout = 500 }
    for k, v in pairs(o or {}) do r[k] = v end
    return pools.build({ conf("a", { group = "g", redis = r }) }).list[1]
  end
  local a = c(); eq(c({ sentinel_nodes = { { host = "y", port = 2 }, { host = "x", port = 1 } } }).id, a.id)
  for _, o in ipairs({ { sentinel_master = "n" }, { database = 1 }, { sentinel_nodes = { { host = "z", port = 1 } } } }) do
    eq(c(o).id ~= a.id, true); eq(c(o).redis_hash ~= a.redis_hash, true)
  end
  for _, o in ipairs({ { sentinel_username = "u" }, { sentinel_password = "p" } }) do eq(c(o).id, a.id); eq(c(o).redis_hash ~= a.redis_hash, true) end
end)
it("other cluster nodes make another pool", function()
  local function c(id, host) return conf(id, { group = "g", redis = { mode = "cluster", cluster_nodes = { { host = host, port = 1 } }, key_prefix = "k", timeout = 500 } }) end
  local b = pools.build({ c("a", "x"), c("b", "y") })
  eq(#b.list, 2); eq(b.list[1].redis_hash ~= b.list[2].redis_hash, true)
end)
it("node and cluster scope never share a pool", function()
  local n = conf("a", { group = "g", limit_scope = "node" }); n.redis = nil
  eq(#pools.build({ n, conf("b", { group = "g" }) }).list, 2)
end)
it("shard and Redis key come from the pool id", function()
  local p = pools.build({ conf("a") }).list[1]
  local shard = ngx.crc32_long("p:a") % 16
  eq(p.shard, shard); eq(p.key, "backend-guard:{bg" .. shard .. "}:p:a")
end)
it("fallback_limit never exceeds the smallest limit", function()
  local b = pools.build({ conf("a", { group = "g", limit = 10, fallback_limit = 8 }), conf("b", { group = "g", limit = 4, fallback_limit = 8 }) })
  eq(b.list[1].fallback_limit, 4)
end)
it("password or timeout changes the connection hash but not the pool id", function()
  local a = pools.build({ conf("a", { group = "g" }) }).list[1]
  local b = pools.build({ conf("a", { group = "g", redis = redis({ password = "test-only" }) }) }).list[1]
  eq(a.id, b.id); eq(a.redis_hash ~= b.redis_hash, true)
end)
it("ngx.null means not set", function()
  local c = conf("a", { group = ngx.null, limit_scope = "node", redis = ngx.null })
  local p = pools.build({ c }).list[1]; eq(p.id, "p:a"); eq(p.redis, nil)
end)
it("two connection configs in one pool: every worker picks the one of the smallest plugin id", function()
  local a = conf("a", { group = "g", redis = redis({ timeout = 100 }) }); local b = conf("b", { group = "g", redis = redis({ timeout = 900 }) })
  eq(pools.build({ a, b }).list[1].redis.timeout, 100); eq(pools.build({ b, a }).list[1].redis.timeout, 100)
end)
T.done()
