-- Pipelined EVALSHA against a standalone Redis, the primary behind Redis Sentinel, or a Redis Cluster shard.
local resty_redis = require "resty.redis"
local to_hex = require("resty.string").to_hex

local unpack = unpack
local ngx_sha1_bin = ngx.sha1_bin
local concat = table.concat
local tostring = tostring
local type = type
local tonumber = tonumber
local pcall = pcall

local KEEPALIVE_MS = 60000
local POOL_SIZE = 64

local _M = {}

-- Cluster clients by "<config hash>:<lane>"; a pipeline keeps state in the instance.
local clients = {}
-- Same keys: how many batches failed. The library asks the nodes in list order and stops at
-- the first one that connects but cannot serve, so each failure moves the start by one node.
local failed = {}
-- One refresh of the slots, in ms: enough to pass three dead nodes with the default timeout.
local REFRESH_MS = 2000

-- Sentinel mode, state by config hash: { host =, port = the last known primary, n = number of the question
-- that gave it, at = time Sentinel was last asked, first = index of the sentinel to ask first,
-- fails = failed batches so far, seen = value of `fails` that the last finished question knew about }.
local primaries = {}
local questions = 0
local ASK_AGAIN = 5  -- s; an old primary cut off by the network still takes writes, so ask now and then

-- Sorted, as in pools.lua: configs that differ only in the order share the known primary and
-- the place in this list where the next question starts.
local function sentinels(conf)
  local list = {}
  for i, n in ipairs(conf.sentinel_nodes or {}) do
    local port = n.port or 26379
    list[i] = { host = n.host, port = port, name = tostring(n.host) .. ":" .. tostring(port) }
  end
  table.sort(list, function(a, b) return a.name < b.name end)
  return list
end

local function conf_hash(conf, with_database)
  local parts = { conf.mode or "", conf.host or "", tostring(conf.port or ""),
                  conf.username or "", conf.password or "", tostring(conf.ssl),
                  tostring(conf.ssl_verify), conf.server_name or "", tostring(conf.timeout) }
  if with_database then parts[#parts + 1] = tostring(conf.database or 0) end
  for _, n in ipairs(conf.cluster_nodes or {}) do
    parts[#parts + 1] = tostring(n.host) .. ":" .. tostring(n.port or 6379)
  end
  if conf.mode == "sentinel" then
    parts[#parts + 1] = conf.sentinel_master or ""
    parts[#parts + 1] = conf.sentinel_username or ""
    parts[#parts + 1] = conf.sentinel_password or ""
    for _, n in ipairs(sentinels(conf)) do parts[#parts + 1] = n.name end
  end
  -- Hashing keeps the password out of pool and cluster names.
  return to_hex(ngx_sha1_bin(concat(parts, "\0")))
end

-- Kong passes ngx.null for unset fields.
local function clean(conf)
  local c = {}
  for k, v in pairs(conf) do
    if v ~= ngx.null then c[k] = v end
  end
  return c
end

local function is_err(r)
  return type(r) == "table" and r[1] == false and type(r[2]) == "string"
end

local function round(cli, cmds, use_eval, script, sha)
  cli:init_pipeline()
  for i = 1, #cmds do
    local args = cmds[i].args or {}
    if use_eval then
      cli:eval(script, 1, cmds[i].key, unpack(args))
    else
      cli:evalsha(sha, 1, cmds[i].key, unpack(args))
    end
  end
  return cli:commit_pipeline()
end

local function fold(res, n, out, map)
  for i = 1, n do
    local r, at = res[i], map and map[i] or i
    if r == nil then
      out[at] = { err = "missing reply" }
    elseif is_err(r) then
      out[at] = { err = r[2] }
    else
      out[at] = { ok = r }
    end
  end
end

-- With both a result and an error, the result is good but the connection must not be used again.
-- Same code for resty.redis and resty.rediscluster: both pipeline eval/evalsha.
local function run(cli, script, sha, calls)
  local res, err = round(cli, calls, false, script, sha)
  if not res then return nil, err end

  local out, redo, map = {}, {}, {}
  fold(res, #calls, out)
  for i = 1, #calls do
    local e = out[i].err
    if e and e:sub(1, 8) == "NOSCRIPT" then
      redo[#redo + 1] = calls[i]
      map[#redo] = i
    end
  end
  if #redo > 0 then
    res, err = round(cli, redo, true, script, sha)
    if not res then
      for i = 1, #redo do out[map[i]] = { err = tostring(err) } end
      return out, tostring(err)
    end
    fold(res, #redo, out, map)
  end
  return out
end

-- A client that is connected and logged in, or nil, err.
local function open(conf, host, port, pool, username, password)
  local red = resty_redis:new()
  local t = conf.timeout or 500
  red:set_timeouts(t, t, t)

  local ok, err = red:connect(host, port, {
    pool = pool,
    pool_size = POOL_SIZE,
    ssl = conf.ssl or false,
    ssl_verify = conf.ssl_verify,
    server_name = conf.server_name,
  })
  if not ok then return nil, "connect failed: " .. tostring(err) end

  if red:get_reused_times() == 0 and password and password ~= "" then
    if username and username ~= "" then
      ok, err = red:auth(username, password)
    else
      ok, err = red:auth(password)
    end
    if not ok then red:close(); return nil, "auth failed: " .. tostring(err) end
  end
  return red
end

local function keep(red)
  if not red:set_keepalive(KEEPALIVE_MS, POOL_SIZE) then red:close() end
end

local function open_redis(conf, host, port, pool)
  local red, err = open(conf, host, port, pool, conf.username, conf.password)
  if not red then return nil, err end
  local database = conf.database or 0
  if database ~= 0 and red:get_reused_times() == 0 then
    local ok
    ok, err = red:select(database)
    if not ok then red:close(); return nil, "select failed: " .. tostring(err) end
  end
  return red
end

local function standalone(conf, script, sha, calls)
  local red, err = open_redis(conf, conf.host, conf.port or 6379, "bg:" .. conf_hash(conf, true))
  if not red then return nil, err end

  local out
  out, err = run(red, script, sha, calls)
  if err or not out then red:close(); return out, err end
  keep(red)
  return out
end

-- Asks the sentinels in turn where the primary is. Returns host, port or nil, err.
local function ask_each(conf, hash, s)
  local nodes, start = sentinels(conf), s.first
  local last = "no sentinel_nodes"
  for i = 0, #nodes - 1 do
    local at = (start - 1 + i) % #nodes + 1
    local n = nodes[at]
    s.first = at % #nodes + 1  -- when the time runs out here, the next question starts after this one
    local red, err = open(conf, n.host, n.port, "bgs:" .. hash .. ":" .. n.name,
                          conf.sentinel_username, conf.sentinel_password)
    if red then
      local addr
      addr, err = red:sentinel("get-master-addr-by-name", conf.sentinel_master)
      if type(addr) == "table" and addr[1] and addr[2] then
        keep(red)
        s.first = at
        local host = addr[1]
        if host:find(":", 1, true) then host = "[" .. host .. "]" end  -- IPv6
        return host, tonumber(addr[2])
      end
      red:close()
      if addr == ngx.null then err = "does not know master " .. conf.sentinel_master end
    end
    last = n.name .. " " .. tostring(err)
  end
  return nil, "sentinel: " .. last
end

-- Socket timeouts count for each read, so only a second thread can bound the whole search.
local function ask_sentinels(conf, hash, s)
  local ask = ngx.thread.spawn(ask_each, conf, hash, s)
  local clock = ngx.thread.spawn(function()
    ngx.sleep(REFRESH_MS / 1000)
    return nil, "sentinel: no answer within " .. REFRESH_MS .. " ms"
  end)
  local ok, host, port = ngx.thread.wait(ask, clock)
  ngx.thread.kill(ask)
  ngx.thread.kill(clock)
  if not ok then return nil, "sentinel: " .. tostring(host) end
  return host, port
end

-- Returns host, port, state or nil, err.
local function find_primary(conf, hash)
  local s, now = primaries[hash], ngx.now()
  if not s then
    s = { n = 0, at = 0, first = 1, fails = 0, seen = 0 }
    primaries[hash] = s
  end
  if not s.host or s.fails ~= s.seen or now - s.at >= ASK_AGAIN or now < s.at then
    s.at = now  -- the other lanes need not ask too
    questions = questions + 1
    local n, fails = questions, s.fails
    local host, port = ask_sentinels(conf, hash, s)
    if host and n > s.n then s.host, s.port, s.n = host, port, n end  -- unless a later question was answered first
    -- No answer: Sentinel is down, maybe not Redis, so go on with the last known primary.
    if not s.host then return nil, port end
    -- A batch that failed meanwhile is not covered by this question.
    if fails > s.seen then s.seen = fails end
  end
  return s.host, s.port, s
end

-- Any error counts, also of one command: a server that takes no writes says so in many ways
-- (READONLY, NOREPLICAS, OOM ...), and one more question to Sentinel is cheap.
local function has_error(out)
  for i = 1, #out do
    if out[i].err then return true end
  end
  return false
end

-- A failed batch is not sent again here, or a command could run twice. It is only counted,
-- so that the next batch asks Sentinel.
local function sentinel(conf, script, sha, calls)
  local hash = conf_hash(conf, true)
  local host, port, s = find_primary(conf, hash)
  if not host then return nil, port end

  local function failed_on(red)
    if red then red:close() end
    s.fails = s.fails + 1
  end

  local red, err = open_redis(conf, host, port, "bg:" .. hash .. ":" .. host .. ":" .. port)
  if not red then failed_on(); return nil, err end
  -- Sentinel may still name the old primary. Redis closes the connections of a primary that is
  -- demoted by Sentinel, so asking once for each connection is enough.
  if red:get_reused_times() == 0 then
    local role
    role, err = red:role()
    if type(role) ~= "table" or role[1] ~= "master" then
      failed_on(red)
      return nil, type(role) == "table" and "sentinel: " .. host .. ":" .. port .. " is not the primary"
                  or "role failed: " .. tostring(err)
    end
  end

  local out
  out, err = run(red, script, sha, calls)
  if err or not out or has_error(out) then failed_on(red); return out, err end
  keep(red)
  return out
end

local function client_id(conf, lane)
  local hash = conf_hash(conf)
  return hash .. ":" .. tostring(lane or 1), hash
end

-- The one library that Kong does not bring along. A failed load is not kept: the next call tries again.
local function cluster_library()
  local ok, lib = pcall(require, "resty.rediscluster")
  if ok then return lib end
  return nil, "cannot load resty.rediscluster (install the rock kong-redis-cluster): " .. tostring(lib):match("[^\n]*")
end

local function cluster_client(conf, lane)
  local id, hash = client_id(conf, lane)
  local cli = clients[id]
  if cli then return cli end
  local rc, missing = cluster_library()
  if not rc then return nil, missing end

  local serv_list = {}
  local nodes, skip = conf.cluster_nodes or {}, failed[id] or 0
  for i = 1, #nodes do
    local n = nodes[(i - 1 + skip) % #nodes + 1]
    serv_list[i] = { ip = n.host, port = n.port or 6379 }
  end
  local t = conf.timeout or 500
  -- rediscluster.new mutates its config: build a fresh one each time.
  local c, err = rc:new({
    name = hash,
    serv_list = serv_list,
    dict_name = "kong_locks",
    connect_timeout = t,
    send_timeout = t,
    read_timeout = t,
    max_connection_attempts = 1,
    max_connection_timeout = REFRESH_MS,
    max_redirection = 1,
    username = conf.username,
    password = conf.password,
    connect_opts = {
      ssl = conf.ssl or false,
      ssl_verify = conf.ssl_verify,
      server_name = conf.server_name,
    },
  })
  if not c then return nil, "cluster client failed: " .. tostring(err) end
  clients[id] = c
  return c
end

local function next_node(conf, lane)
  local id = client_id(conf, lane)
  clients[id] = nil
  failed[id] = (failed[id] or 0) + 1
end

local function cluster(conf, script, sha, calls, lane)
  local cli, out, err
  cli, err = cluster_client(conf, lane)
  if cli then out, err = run(cli, script, sha, calls) end
  if out and not err then return out end
  next_node(conf, lane)  -- drops the client and its half-built pipeline
  return out, err
end

-- Why no batch can ever work with this config, in one line, or nil.
function _M.unusable(conf)
  if conf.mode ~= "cluster" then return nil end
  local _, missing = cluster_library()
  return missing
end

-- calls[i] = { key = , args = }. Returns { { ok = reply } | { err = msg } } in
-- order, or nil, err when the whole batch failed.
function _M.pipeline_eval(conf, script, sha, calls, lane)
  if #calls == 0 then return {} end
  local fn = conf.mode == "cluster" and cluster or conf.mode == "sentinel" and sentinel or standalone
  local ok, out, err = pcall(fn, clean(conf), script, sha, calls, lane)
  if not ok then return nil, "redis error: " .. tostring(out) end
  if out then return out end
  return nil, err
end

return _M
