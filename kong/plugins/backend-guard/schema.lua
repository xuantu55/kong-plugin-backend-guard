local typedefs = require "kong.db.schema.typedefs"
local null = ngx.null

local PREFIX_PAT = "^[%w_.:-]+$"
local function nodes_len(nodes)
  if not nodes or nodes == null then return 0 end
  return #nodes
end

local SENTINEL_FIELDS = { "sentinel_master", "sentinel_username", "sentinel_password" }

local function redis_validate(r)
  if r.mode ~= "sentinel" then
    for _, k in ipairs(SENTINEL_FIELDS) do
      if r[k] and r[k] ~= null then return nil, "redis " .. k .. " is only for sentinel mode" end
    end
    if nodes_len(r.sentinel_nodes) > 0 then
      return nil, "redis sentinel_nodes is only for sentinel mode"
    end
  end
  if r.mode == "standalone" then
    if not r.host or r.host == null then
      return nil, "redis host is required for standalone mode"
    end
    if nodes_len(r.cluster_nodes) > 0 then
      return nil, "redis cluster_nodes must not be set for standalone mode"
    end
  elseif r.mode == "cluster" then
    if nodes_len(r.cluster_nodes) < 1 then
      return nil, "redis cluster_nodes are required for cluster mode"
    end
    if r.host and r.host ~= null then
      return nil, "redis host must not be set for cluster mode"
    end
    if r.database ~= nil and r.database ~= null and r.database ~= 0 then
      return nil, "redis database must not be set for cluster mode"
    end
  elseif r.mode == "sentinel" then
    if not r.sentinel_master or r.sentinel_master == null then
      return nil, "redis sentinel_master is required for sentinel mode"
    end
    if nodes_len(r.sentinel_nodes) < 1 then
      return nil, "redis sentinel_nodes are required for sentinel mode"
    end
    if (r.host and r.host ~= null) or nodes_len(r.cluster_nodes) > 0 then
      return nil, "redis host and cluster_nodes must not be set for sentinel mode"
    end
  end
  return true
end

local redis_record = {
  type = "record",
  required = false,
  fields = {
    { mode = { type = "string", required = true, one_of = { "standalone", "cluster", "sentinel" } } },
    { host = typedefs.host },
    { port = typedefs.port({ default = 6379 }) },
    { database = { type = "integer", default = 0 } },
    { cluster_nodes = {
        type = "array",
        elements = {
          type = "record",
          fields = {
            { host = typedefs.host({ required = true }) },
            { port = typedefs.port({ required = true }) },
          },
        },
      },
    },
    { sentinel_master = { type = "string", len_min = 1 } },
    { sentinel_nodes = {
        type = "array",
        elements = {
          type = "record",
          fields = {
            { host = typedefs.host({ required = true }) },
            { port = typedefs.port({ required = true, default = 26379 }) },
          },
        },
      },
    },
    { sentinel_username = { type = "string", encrypted = true, referenceable = true } },
    { sentinel_password = { type = "string", encrypted = true, referenceable = true, len_min = 0 } },
    { username = { type = "string", encrypted = true, referenceable = true } },
    { password = { type = "string", encrypted = true, referenceable = true, len_min = 0 } },
    { ssl = { type = "boolean", default = false } },
    { ssl_verify = { type = "boolean", default = true } },
    { server_name = typedefs.sni({ required = false }) },
    { timeout = { type = "integer", default = 500, between = { 50, 1000 } } },
    { key_prefix = { type = "string", default = "backend-guard", len_min = 1, len_max = 64, match = PREFIX_PAT } },
  },
  custom_validator = redis_validate,
}

return {
  name = "backend-guard",
  fields = {
    { consumer = typedefs.no_consumer },
    { protocols = {
        type = "set",
        required = true,
        default = { "http", "https" },
        elements = { type = "string", one_of = { "http", "https" } },
      },
    },
    {
      config = {
        type = "record",
        fields = {
          { limit = { type = "integer", required = true, gt = 0 } },
          { limit_scope = { type = "string", required = true, one_of = { "node", "cluster" } } },
          { hold_timeout = { type = "number", between = { 0, 5 } } },
          { hold_max = { type = "integer", gt = 0 } },
          { fallback_limit = { type = "integer", default = 1, between = { 0, 2147483647 } } },
          { group = { type = "string", len_min = 1, len_max = 64, match = "^[%w_.-]+$" } },
          { retry_after = { type = "integer", default = 1, between = { 1, 3600 } } },
          { enforce = { type = "boolean", default = true } },
          { redis = redis_record },
        },
        entity_checks = {
          { conditional = {
              if_field = "limit_scope",
              if_match = { eq = "cluster" },
              then_field = "hold_timeout",
              then_match = { required = true },
            },
          },
          { custom_entity_check = {
              field_sources = { "limit_scope", "hold_timeout", "redis", "limit", "fallback_limit" },
              fn = function(cfg)
                if cfg.limit_scope == "cluster" then
                  if cfg.redis == nil or cfg.redis == null then
                    return nil, "redis is required when limit_scope is cluster"
                  end
                elseif cfg.limit_scope == "node" then
                  if cfg.redis ~= nil and cfg.redis ~= null then
                    return nil, "redis must not be set when limit_scope is node"
                  end
                end
                if cfg.fallback_limit > cfg.limit then
                  return nil, "fallback_limit must not be greater than limit"
                end
                return true
              end,
            },
          },
        },
      },
    },
  },
}
