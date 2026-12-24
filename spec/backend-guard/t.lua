-- Smallest test helper: it(name, fn), eq, near, done.
local T, bad, n = {}, 0, 0
local function show(v)
  if type(v) ~= "table" then return tostring(v) end
  local o = {}
  for k, x in pairs(v) do o[#o + 1] = tostring(k) .. "=" .. show(x) end
  table.sort(o)
  return "{" .. table.concat(o, ",") .. "}"
end
function T.eq(got, want, what)
  if show(got) ~= show(want) then
    error((what or "value") .. ": got " .. show(got) .. ", want " .. show(want), 2)
  end
end
function T.near(got, want, eps, what)
  if type(got) ~= "number" or math.abs(got - want) > eps then
    error((what or "value") .. ": got " .. tostring(got) .. ", want ~" .. want, 2)
  end
end
function T.it(name, fn)
  n = n + 1
  local ok, err = xpcall(fn, debug.traceback)
  if not ok then bad = bad + 1; print("FAIL " .. name .. "\n" .. err) else print("ok   " .. name) end
end
function T.done()
  print(n .. " cases, " .. bad .. " failed")
  os.exit(bad == 0 and n > 0 and 0 or 1)
end
return T
