-- Open-loop load. usage: gen.lua <schedule> <result> <epoch start>
-- schedule line: id at_ms service_ms host [give_up_ms]   result line: id planned sent done status
local start = tonumber(arg[3])
local out = assert(io.open(arg[2], "w"))
local jobs = {}
for l in io.lines(arg[1]) do
  local id, at, ms, host, quit = l:match("^(%S+) (%S+) (%S+) (%S+) ?(%S*)$")
  jobs[#jobs + 1] = { id = id, at = start + at / 1000, ms = ms, host = host, quit = tonumber(quit) }
end
local function now() ngx.update_time() return ngx.now() end
local function one(j)
  local sent, status = now(), "error"
  local s = ngx.socket.tcp()
  s:settimeouts(3000, 3000, j.quit or 30000)
  local ok, err = s:connect(j.host, 8000, { pool_size = 4000 })
  if not ok then status = "connect" else
    ok = s:send("GET / HTTP/1.1\r\nHost: x\r\nx-id: " .. j.id .. "\r\nx-ms: " .. j.ms .. "\r\n\r\n")
    local line, len, close
    if ok then line, err = s:receive("*l") end
    if line then
      status = line:match("^HTTP/1%.1 (%d+)") or "error"
      repeat
        line = s:receive("*l")
        if line then
          local k, v = line:lower():match("^([^:]+):%s*(.-)%s*$")
          if k == "content-length" then len = tonumber(v) elseif k == "connection" then close = v == "close" end
        end
      until not line or line == ""
      if len and s:receive(len) and not close then s:setkeepalive(20000, 4000) else s:close() end
    else status = err == "timeout" and (j.quit and "gave_up" or "timeout") or "reset"; s:close() end
  end
  out:write(string.format("%s %.3f %.3f %.3f %s\n", j.id, j.at, sent, now(), status))
end
local threads = {}
for i, j in ipairs(jobs) do
  local wait = j.at - now()
  if wait > 0 then ngx.sleep(wait) end
  threads[i] = ngx.thread.spawn(one, j)
end
for _, t in ipairs(threads) do ngx.thread.wait(t) end
out:close()
