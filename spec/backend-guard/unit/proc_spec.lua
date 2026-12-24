local T = require "t"
local proc = require "kong.plugins.backend-guard.proc"
local it, eq = T.it, T.eq
local function spawn() local f = io.popen("sleep 30 >/dev/null 2>&1 & echo $!"); local pid = tonumber(f:read("*l")); f:close(); return pid end

it("a process lives until it is killed, and its start time does not change", function()
  local pid = spawn(); local at = proc.started(pid); eq(at:match("^%d+$") ~= nil, true)
  eq(proc.alive(pid, at), true); eq(proc.alive(pid, ""), true); eq(proc.alive(pid), true); ngx.sleep(0.05); eq(proc.started(pid), at)
  os.execute("kill -9 " .. pid); ngx.sleep(0.2)
  eq(proc.alive(4194399, at), false); eq(proc.started(4194399), nil)
end)
it("a pid that another process has now is not the old one", function()
  local pid = spawn(); eq(proc.alive(pid, tostring(tonumber(proc.started(pid)) - 1)), false); os.execute("kill -9 " .. pid)
end)
it("a name with spaces and brackets does not shift the fields", function()
  os.execute("cp /bin/sleep '/tmp/a) S 1 (b' && chmod +x '/tmp/a) S 1 (b'")
  local f = io.popen("'/tmp/a) S 1 (b' 30 >/dev/null 2>&1 & echo $!"); local pid = tonumber(f:read("*l")); f:close(); ngx.sleep(0.1)
  local near = spawn(); local a, b = tonumber(proc.started(pid)), tonumber(proc.started(near)); T.near(a, b, 100)
  os.execute("kill -9 " .. pid .. " " .. near)
end)
T.done()
