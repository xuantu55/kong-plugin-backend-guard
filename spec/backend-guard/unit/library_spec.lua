-- Runs without resty.rediscluster: run-unit.sh does not put vendor/ on the path.
local T = require "t"
local redis = require "kong.plugins.backend-guard.redis"
local it, eq = T.it, T.eq
local nodes = { { host = "127.0.0.1", port = 1 } }
local calls = { { key = "k", args = {} } }

it("a missing cluster library is named with its rock, for cluster mode only", function()
  local why = redis.unusable({ mode = "cluster", cluster_nodes = nodes })
  eq(type(why), "string"); eq(why:find("resty.rediscluster", 1, true) ~= nil, true); eq(why:find("kong-redis-cluster", 1, true) ~= nil, true)
  eq(why:find("\n", 1, true), nil)  -- one line in the log
  eq(redis.unusable({ mode = "standalone", host = "127.0.0.1" }), nil)
  eq(redis.unusable({ mode = "sentinel", sentinel_nodes = nodes }), nil)
end)
it("a batch then fails with the same reason", function()
  local conf = { mode = "cluster", cluster_nodes = nodes }
  local out, err = redis.pipeline_eval(conf, "return 1", "x", calls, 1)
  eq(out, nil); eq(err, redis.unusable(conf))
end)
it("with the library there is nothing to say", function()
  package.loaded["kong.plugins.backend-guard.redis"] = nil
  package.loaded["resty.rediscluster"] = { new = function() return nil, "no" end }
  local fresh = require "kong.plugins.backend-guard.redis"
  eq(fresh.unusable({ mode = "cluster", cluster_nodes = nodes }), nil)
end)
T.done()
