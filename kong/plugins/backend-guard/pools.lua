local to_hex = require("resty.string").to_hex
local null = ngx.null

local function unset(v)
  return v == nil or v == null
end

local function present(v)
  if unset(v) then return nil end
  return v
end

local function sort_nodes(nodes)
  local copy = {}
  for i, n in ipairs(nodes) do
    copy[i] = { host = n.host, port = n.port }
  end
  table.sort(copy, function(a, b)
    if a.host == b.host then return a.port < b.port end
    return a.host < b.host
  end)
  return copy
end

local function redis_identity(r)
  if not r or unset(r) then return "" end
  local parts = { r.mode or "" }
  if r.mode == "cluster" then
    for _, n in ipairs(sort_nodes(r.cluster_nodes or {})) do
      parts[#parts + 1] = n.host .. ":" .. tostring(n.port)
    end
  elseif r.mode == "sentinel" then
    parts[#parts + 1] = r.sentinel_master or ""
    for _, n in ipairs(sort_nodes(r.sentinel_nodes or {})) do
      parts[#parts + 1] = n.host .. ":" .. tostring(n.port)
    end
    parts[#parts + 1] = tostring(r.database or 0)
  else
    parts[#parts + 1] = r.host or ""
    parts[#parts + 1] = tostring(r.port or 6379)
    parts[#parts + 1] = tostring(r.database or 0)
  end
  parts[#parts + 1] = r.key_prefix or "backend-guard"
  return table.concat(parts, "\0")
end

local function redis_conn_identity(r)
  if not r or unset(r) then return "" end
  local keys = { "mode", "host", "port", "database", "username", "password", "ssl", "ssl_verify",
    "server_name", "timeout", "key_prefix", "cluster_nodes",
    "sentinel_master", "sentinel_username", "sentinel_password", "sentinel_nodes" }
  local parts = {}
  for _, k in ipairs(keys) do
    local v = r[k]
    if (k == "cluster_nodes" or k == "sentinel_nodes") and type(v) == "table" and #v > 0 then
      for _, n in ipairs(sort_nodes(v)) do
        parts[#parts + 1] = (k == "cluster_nodes" and "n:" or "s:") .. n.host .. ":" .. tostring(n.port)
      end
    elseif not unset(v) then
      parts[#parts + 1] = k .. "=" .. tostring(v)
    end
  end
  return table.concat(parts, "\0")
end

local function hash8(scope, redis)
  local blob = (scope or "") .. "\0" .. redis_identity(redis)
  return to_hex(ngx.sha1_bin(blob)):sub(1, 8)
end

local function pool_id(cfg)
  if unset(cfg.group) then
    return "p:" .. cfg.__plugin_id
  end
  return "g:" .. cfg.group .. ":" .. hash8(cfg.limit_scope, cfg.redis)
end

local function key_prefix(cfg)
  local r = cfg.redis
  if r and not unset(r) and r.key_prefix then return r.key_prefix end
  return "backend-guard"
end

local _M = {}

function _M.build(configs)
  if not configs or #configs == 0 then
    return { list = {}, by_plugin = {} }
  end

  local buckets, group_ids, order = {}, {}, {}
  for _, cfg in ipairs(configs) do
    local id = pool_id(cfg)
    if not buckets[id] then
      buckets[id] = {}
      order[#order + 1] = id
    end
    buckets[id][#buckets[id] + 1] = cfg
    local gname = present(cfg.group)
    if gname then
      group_ids[gname] = group_ids[gname] or {}
      group_ids[gname][id] = true
    end
  end

  local pools, by_plugin = {}, {}
  for _, id in ipairs(order) do
    local cfgs = buckets[id]
    table.sort(cfgs, function(a, b) return a.__plugin_id < b.__plugin_id end)
    local lead = cfgs[1]
    local limit, fallback = lead.limit, lead.fallback_limit
    local lim_differ, fb_differ = false, false
    for i = 2, #cfgs do
      local c = cfgs[i]
      if c.limit ~= limit then lim_differ = true end
      if c.fallback_limit ~= fallback then fb_differ = true end
      if c.limit < limit then limit = c.limit end
      if c.fallback_limit < fallback then fallback = c.fallback_limit end
    end
    if fallback > limit then fallback = limit end

    local shard = ngx.crc32_long(id) % 16
    local prefix = key_prefix(lead)
    local redis = present(lead.redis)
    local gname = present(lead.group)
    local h8 = id:match(":(%x%x%x%x%x%x%x%x)$")

    local split = false
    if gname then
      local n = 0
      for _ in pairs(group_ids[gname]) do n = n + 1 end
      split = n > 1
    end

    local label = lead.__plugin_id
    if gname then
      label = split and (gname .. ":" .. h8) or gname
    end

    local p = {
      id = id,
      label = label,
      scope = lead.limit_scope,
      limit = limit,
      fallback_limit = fallback,
      conflict = lim_differ or fb_differ or split,
      shard = shard,
      key = prefix .. ":{bg" .. shard .. "}:" .. id,
      redis = redis,
      redis_hash = redis and to_hex(ngx.sha1_bin(redis_conn_identity(redis))) or nil,
    }
    pools[id] = p
    for _, c in ipairs(cfgs) do
      by_plugin[c.__plugin_id] = p
    end
  end

  local list = {}
  for _, id in ipairs(order) do
    list[#list + 1] = pools[id]
  end
  return { list = list, by_plugin = by_plugin }
end

return _M
