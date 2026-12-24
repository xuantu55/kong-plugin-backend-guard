local M = {}

local GAUGES = {
  { name = "inflight", key = "in" },
  { name = "waiting", key = "wait" },
  { name = "over_inflight", key = "over" },
  { name = "lease", key = "lease" },
  { name = "nodes", key = "nodes" },
}

local COUNTERS = {
  { name = "rejected_total", key = "rejected" },
  { name = "would_reject_total", key = "would_reject" },
  { name = "aborted_total", key = "aborted" },
  { name = "reclaimed_total", key = "reclaimed" },
  { name = "recovery_windows_total", key = "recovery" },
}

local function pool_label(pool)
  return pool.label or pool.group or pool.id
end

local function dict_num(dict, key)
  return dict:get(key) or 0
end

local function take_counter(dict, key)
  local v = dict:get(key)
  if not v or v == 0 then
    return 0
  end
  dict:incr(key, -v)
  return v
end

function M.new(dict, prefix, get_prometheus)
  return setmetatable({
    _dict = dict,
    _prefix = prefix,
    _get_prometheus = get_prometheus,
    _metrics = nil,
    _seen = {},
  }, { __index = M })
end

-- Not ready is not remembered: prometheus may start later than this plugin.
function M:_prometheus()
  if self._metrics then
    return self._metrics
  end
  local ok, prom = pcall(self._get_prometheus)
  if not ok or not prom then
    return nil
  end
  local m = {
    inflight = prom:gauge(self._prefix .. "_inflight", "", { "pool" }),
    waiting = prom:gauge(self._prefix .. "_waiting", "", { "pool" }),
    over_inflight = prom:gauge(self._prefix .. "_over_inflight", "", { "pool" }),
    lease = prom:gauge(self._prefix .. "_lease", "", { "pool" }),
    nodes = prom:gauge(self._prefix .. "_nodes", "", { "pool" }),
    sync_age_seconds = prom:gauge(self._prefix .. "_sync_age_seconds", "", { "pool" }),
    never_synced = prom:gauge(self._prefix .. "_never_synced", "", { "pool" }),
    config_conflict = prom:gauge(self._prefix .. "_config_conflict", "", { "pool" }),
    rejected_total = prom:counter(self._prefix .. "_rejected_total", "", { "pool" }),
    would_reject_total = prom:counter(self._prefix .. "_would_reject_total", "", { "pool" }),
    aborted_total = prom:counter(self._prefix .. "_aborted_total", "", { "pool" }),
    reclaimed_total = prom:counter(self._prefix .. "_reclaimed_total", "", { "pool" }),
    recovery_windows_total = prom:counter(self._prefix .. "_recovery_windows_total", "", { "pool" }),
    dict_free_bytes = prom:gauge(self._prefix .. "_dict_free_bytes", ""),
    sync_batch_seconds = prom:histogram(self._prefix .. "_sync_batch_seconds", ""),
  }
  self._metrics = m
  return m
end

-- Every worker needs this: a scrape may hit a worker that never owns the lock.
function M:register()
  return self:_prometheus() ~= nil
end

function M:push(pools, now)
  local prom = self:_prometheus()
  local current = {}
  for _, pool in ipairs(pools) do
    current[pool_label(pool)] = true
    if not prom then
      goto continue
    end
    local id, label = pool.id, { pool_label(pool) }
    local base = id .. ":"
    for _, g in ipairs(GAUGES) do
      prom[g.name]:set(dict_num(self._dict, base .. g.key), label)
    end
    if pool.scope == "node" then
      prom.lease:set(pool.limit or 0, label)
      prom.sync_age_seconds:set(0, label)
      prom.never_synced:set(0, label)
    else
      local ok_at = self._dict:get(base .. "ok_at")
      if ok_at and ok_at > 0 then
        prom.sync_age_seconds:set(now - ok_at, label)
        prom.never_synced:set(0, label)
      else
        prom.never_synced:set(1, label)
        prom.sync_age_seconds:set(now - dict_num(self._dict, base .. "since"), label)
        prom.lease:set(0, label)
      end
    end
    prom.config_conflict:set(pool.conflict and 1 or 0, label)
    for _, c in ipairs(COUNTERS) do
      local delta = take_counter(self._dict, base .. c.key)
      if delta ~= 0 then
        prom[c.name]:inc(delta, label)
      end
    end
    ::continue::
  end

  if prom then
    prom.dict_free_bytes:set(self._dict:free_space())
    for label in pairs(self._seen) do
      if not current[label] then
        local l = { label }
        for _, g in ipairs(GAUGES) do
          prom[g.name]:del(l)
        end
        prom.sync_age_seconds:del(l)
        prom.never_synced:del(l)
        prom.config_conflict:del(l)
      end
    end
  end
  self._seen = current
end

function M:observe_batch(seconds)
  local prom = self:_prometheus()
  if prom then
    prom.sync_batch_seconds:observe(seconds)
  end
end

return M
