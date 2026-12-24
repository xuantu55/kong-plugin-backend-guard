local T = require "t"
_G.kong = _G.kong or { configuration = {}, log = {} }
local Entity = require "kong.db.schema.entity"
local def = require "kong.plugins.backend-guard.schema"
local record; for _, f in ipairs(def.fields) do if f.config then record = f.config end end
local S = assert(Entity.new({ name = "cfg", primary_key = { "limit" }, fields = record.fields, entity_checks = record.entity_checks }))
local it, eq = T.it, T.eq
local function try(o)
  local v, err = S:process_auto_fields(o, "insert"); if not v then return nil, err end
  local ok, e = S:validate(v); return ok and v or nil, e
end
local function red(o) local r = { mode = "standalone", host = "r" }; for k, v in pairs(o or {}) do r[k] = v end; return r end
local function good(o) local v, e = try(o); if not v then error(T and require("inspect")(e), 2) end; return v end
local function bad(o) eq((try(o)), nil) end

it("node defaults; hold_timeout stays empty (a default would hide the missing field in cluster scope)", function()
  local v = good({ limit = 5, limit_scope = "node" }); eq(v.hold_timeout == nil or v.hold_timeout == ngx.null, true); eq(v.fallback_limit, 1); eq(v.retry_after, 1); eq(v.enforce, true)
end)
it("cluster defaults", function()
  local r = good({ limit = 5, limit_scope = "cluster", hold_timeout = 0, redis = red() }).redis
  eq(r.port, 6379); eq(r.database, 0); eq(r.ssl, false); eq(r.ssl_verify, true); eq(r.timeout, 500); eq(r.key_prefix, "backend-guard")
end)
it("required fields", function() bad({ limit_scope = "node" }); bad({ limit = 5 }) end)
it("limit and fallback bounds", function()
  bad({ limit = 0, limit_scope = "node" }); good({ limit = 1, limit_scope = "node", fallback_limit = 1 })
  bad({ limit = 3, limit_scope = "node", fallback_limit = 4 }); good({ limit = 3, limit_scope = "node", fallback_limit = 0 })
end)
it("cluster needs redis and hold_timeout, node forbids redis", function()
  bad({ limit = 5, limit_scope = "cluster", hold_timeout = 1 }); bad({ limit = 5, limit_scope = "cluster", redis = red() })
  bad({ limit = 5, limit_scope = "node", redis = red() })
end)
it("hold bounds", function()
  bad({ limit = 5, limit_scope = "node", hold_timeout = 5.1 }); bad({ limit = 5, limit_scope = "node", hold_timeout = -1 })
  good({ limit = 5, limit_scope = "node", hold_timeout = 0.5, hold_max = 1 }); bad({ limit = 5, limit_scope = "node", hold_max = 0 })
end)
it("group characters", function()
  good({ limit = 5, limit_scope = "node", group = "Loan_api.v1-x" }); bad({ limit = 5, limit_scope = "node", group = "a:b" })
  bad({ limit = 5, limit_scope = "node", group = "" }); bad({ limit = 5, limit_scope = "node", group = ("a"):rep(65) })
end)
it("retry_after bounds", function() bad({ limit = 5, limit_scope = "node", retry_after = 0 }); bad({ limit = 5, limit_scope = "node", retry_after = 3601 }) end)
local function cl(r) return { limit = 5, limit_scope = "cluster", hold_timeout = 1, redis = r } end
it("redis modes do not mix", function()
  bad(cl({ mode = "standalone" })); bad(cl({ mode = "cluster" })); bad(cl({ mode = "cluster", cluster_nodes = {} })); bad(cl({ host = "r" }))
  good(cl({ mode = "cluster", cluster_nodes = { { host = "a", port = 6379 } } })); bad(cl({ mode = "cluster", host = "r", cluster_nodes = { { host = "a", port = 6379 } } }))
  bad(cl(red({ cluster_nodes = { { host = "a", port = 6379 } } }))); bad(cl({ mode = "cluster", database = 1, cluster_nodes = { { host = "a", port = 6379 } } }))
end)
local function sen(o) local r = { mode = "sentinel", sentinel_master = "m", sentinel_nodes = { { host = "s1" } } }; for k, v in pairs(o or {}) do r[k] = v end; return r end
it("sentinel: needs a master name and nodes, takes a database, does not mix with the other modes", function()
  local r = good(cl(sen({ database = 2 }))).redis; eq(r.sentinel_nodes[1].port, 26379); eq(r.database, 2)
  bad(cl({ mode = "sentinel" })); bad(cl({ mode = "sentinel", sentinel_master = "m" })); bad(cl(sen({ sentinel_nodes = {} })))
  bad(cl({ mode = "sentinel", sentinel_nodes = { { host = "s1" } } })); bad(cl(sen({ sentinel_master = "" }))); bad(cl(sen({ sentinel_nodes = { { port = 1 } } })))
  bad(cl(sen({ host = "r" }))); bad(cl(sen({ cluster_nodes = { { host = "a", port = 6379 } } })))
  for k, v in pairs({ sentinel_master = "m", sentinel_nodes = { { host = "s1" } }, sentinel_username = "u", sentinel_password = "p" }) do
    bad(cl(red({ [k] = v }))); bad(cl({ mode = "cluster", cluster_nodes = { { host = "a", port = 6379 } }, [k] = v }))
  end
end)
it("redis timeout and prefix", function()
  bad(cl(red({ timeout = 49 }))); bad(cl(red({ timeout = 1001 }))); bad(cl(red({ key_prefix = "a{b}" }))); bad(cl(red({ key_prefix = "" }))); good(cl(red({ key_prefix = "a:b.c_d-1" })))
end)
it("secrets are referenceable and encrypted", function()
  local r; for _, f in ipairs(record.fields) do if f.redis then r = f.redis end end
  for _, f in ipairs(r.fields) do for _, k in ipairs({ "username", "password", "sentinel_username", "sentinel_password" }) do if f[k] then eq(f[k].referenceable, true, k); eq(f[k].encrypted, true, k) end end end
end)
it("plugin cannot be put on a consumer and speaks only http", function()
  local seen = {}; for _, f in ipairs(def.fields) do for k, v in pairs(f) do seen[k] = v end end
  eq(seen.consumer ~= nil, true); eq(seen.consumer.eq, ngx.null); eq(seen.protocols.default, { "http", "https" })
end)
it("every cluster node needs a host", function()
  bad({ limit = 5, limit_scope = "cluster", hold_timeout = 0, redis = { mode = "cluster", cluster_nodes = { { port = 6379 } } } })
end)
it("the old name redis.nodes is refused", function()
  bad(cl({ mode = "cluster", nodes = { { host = "a", port = 6379 } } }))
  bad(cl({ mode = "cluster", nodes = { { host = "a", port = 6379 } }, cluster_nodes = { { host = "a", port = 6379 } } }))
end)
T.done()
