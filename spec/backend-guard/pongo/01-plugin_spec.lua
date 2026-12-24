-- Runs under Pongo (https://github.com/Kong/kong-pongo), to test the plugin on several Kong versions:
--   pongo run ./spec/backend-guard/pongo
-- Redis Cluster, failures and load are tested by the scripts next to this directory.
local helpers = require "spec.helpers"
local cjson = require "cjson"

local CONFIG = [[
_format_version: "3.0"
services:
- name: up
  url: http://%s:%d
  retries: 0
  routes:
  - name: node
    paths: [ /node ]
    plugins:
    - name: backend-guard
      config: { limit: 2, limit_scope: node }
  - name: dry
    paths: [ /dry ]
    plugins:
    - name: backend-guard
      config: { limit: 1, limit_scope: node, enforce: false }
  - name: shared
    paths: [ /shared ]
    plugins:
    - name: backend-guard
      config:
        limit: 4
        limit_scope: cluster
        hold_timeout: 0
        fallback_limit: 1
        redis: { mode: standalone, host: "%s", port: %d, key_prefix: "%s" }
]]

-- Not the default ./servroot: Kong cannot chown files in a directory mounted from macOS.
local PREFIX = "/tmp/backend-guard-servroot"
local CONFIG_FILE = "/tmp/backend-guard.yml"

-- n requests at the same time; each stays in the backend for one second.
local function at_once(path, n)
  local threads, count = {}, {}
  for i = 1, n do
    threads[i] = ngx.thread.spawn(function()
      local client = helpers.proxy_client(10000)
      local res = assert(client:get(path .. "/delay/1"))
      local body = assert(res:read_body())
      client:close()
      return res.status, body, res.headers
    end)
  end
  local rejected
  for i = 1, n do
    local ok, status, body, headers = ngx.thread.wait(threads[i])
    assert(ok, status)
    count[status] = (count[status] or 0) + 1
    if status == 429 then rejected = { body = body, headers = headers } end
  end
  return count, rejected
end

describe("backend-guard", function()
  lazy_setup(function()
    local key_prefix = "bg-" .. ngx.now() .. "-" .. ngx.worker.pid()
    -- Not helpers.make_yaml_file: it changes the indentation.
    local f = assert(io.open(CONFIG_FILE, "w"))
    f:write(CONFIG:format(helpers.mock_upstream_host, helpers.mock_upstream_port, helpers.redis_host,
      helpers.redis_port, key_prefix))
    f:close()
    assert(helpers.start_kong({
      prefix = PREFIX,
      database = "off",
      plugins = "bundled,backend-guard",
      nginx_conf = "spec/fixtures/custom_nginx.template",
      nginx_http_lua_shared_dict = "kong_backend_guard 10m",
      declarative_config = CONFIG_FILE,
    }))
  end)
  lazy_teardown(function() helpers.stop_kong(PREFIX) end)

  it("rejects what is over the limit of a node, and gives the slots back", function()
    local count, rejected = at_once("/node", 5)
    assert.same({ [200] = 2, [429] = 3 }, count)
    local body = cjson.decode(rejected.body)
    assert.equal("backend-guard", body.source)
    assert.equal("capacity", body.reason)
    assert.truthy(tonumber(rejected.headers["Retry-After"]))
    assert.same({ [200] = 2 }, (at_once("/node", 2)))
  end)

  it("lets everything pass when enforce is off", function()
    assert.same({ [200] = 3 }, (at_once("/dry", 3)))
  end)

  it("gets the whole limit from Redis", function()
    -- Before it has a lease the node may use only fallback_limit, which is 1.
    helpers.wait_until(function()
      local count = at_once("/shared", 6)
      assert((count[200] or 0) <= 4, "over the limit")
      return count[200] == 4 and count[429] == 2
    end, 20)
  end)
end)
