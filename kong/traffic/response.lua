local M = {}

local MESSAGES = {
  busy = "Backend capacity limit reached; retry after the suggested delay.",
  unavailable = "Backend guard is temporarily unavailable.",
}

function M.exit(kong_response, opts)
  local kind = opts.kind
  local retry_after = opts.retry_after
  local r = (opts.random or math.random)()
  local v = retry_after * (1 + r)
  local cap = 2 * retry_after
  if v > cap then
    v = cap
  end
  local after = math.floor(v * 10 + 0.5) / 10
  local header_after = math.ceil(after)

  local status_code, status, reason
  if kind == "busy" then
    status_code, status, reason = 429, "busy", "capacity"
  else
    status_code, status, reason = 503, "error", "guard_unavailable"
  end

  local body = {
    schema_version = 2,
    source = opts.source or "backend-guard",
    status = status,
    reason = reason,
    retry = { after_seconds = after },
    message = MESSAGES[kind] or MESSAGES.unavailable,
  }

  return kong_response.exit(status_code, body, {
    ["Content-Type"] = "application/json",
    ["Retry-After"] = tostring(header_after),
  })
end

return M