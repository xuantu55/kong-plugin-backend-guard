-- Is a process that this node knew by its pid still the same one?
local signal = require "resty.signal"

local M = {}

-- Start time of a process in clock ticks since boot, as a string; nil when /proc does not tell.
function M.started(pid)
  local f = io.open("/proc/" .. pid .. "/stat")
  if not f then return nil end
  local s = f:read("*a")
  f:close()
  -- field 2 is the name in brackets and may hold anything; the start time is field 22
  local rest, n = s and s:match("^.*%) (.*)$"), 2
  for v in (rest or ""):gmatch("%S+") do
    n = n + 1
    if n == 22 then return v end
  end
end

-- start: what started() gave for the process, nil or "" when unknown. When in doubt it is alive.
function M.alive(pid, start)
  local ok, err = signal.kill(pid, 0)
  if not ok and err == "No such process" then return false end
  if not start or start == "" then return true end
  local now = M.started(pid)
  return now == nil or now == start
end

return M
