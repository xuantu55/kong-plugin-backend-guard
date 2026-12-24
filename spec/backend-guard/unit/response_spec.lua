local T = require "t"
local response = require "kong.plugins.backend-guard.response"
local it, eq = T.it, T.eq
local function call(kind, retry, r)
  local got
  response.exit({ exit = function(status, body, headers) got = { status = status, body = body, headers = headers }; return got end },
                { source = "backend-guard", kind = kind, retry_after = retry, random = function() return r end })
  return got
end
it("429 body and header", function()
  local g = call("busy", 1, 0.44)
  eq(g.status, 429); eq(g.headers["Retry-After"], "2"); eq(g.headers["Content-Type"], "application/json")
  eq(g.body.schema_version, 2); eq(g.body.source, "backend-guard"); eq(g.body.status, "busy"); eq(g.body.reason, "capacity"); eq(g.body.retry.after_seconds, 1.4)
  eq(type(g.body.message), "string")
end)
it("503 body", function() local g = call("unavailable", 1, 0); eq(g.status, 503); eq(g.body.status, "error"); eq(g.body.reason, "guard_unavailable") end)
it("delay stays inside [retry_after, 2 x retry_after] and the header is rounded up", function()
  eq(call("busy", 3, 0).headers["Retry-After"], "3"); eq(call("busy", 3, 0).body.retry.after_seconds, 3)
  eq(call("busy", 3, 0.99999).body.retry.after_seconds, 6); eq(call("busy", 3, 0.99999).headers["Retry-After"], "6")
end)
T.done()
