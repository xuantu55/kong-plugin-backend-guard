local SOURCE = [==[
-- KEYS[1] pool hash. ARGV: node id, limit, fallback, held, need, demand, seq
-- Node field: held|need|demand|seq|expires(ms). Extra fields: last, grace.
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local key, me = KEYS[1], ARGV[1]
local N, fallback = tonumber(ARGV[2]), tonumber(ARGV[3])
local held, need, demand = tonumber(ARGV[4]), tonumber(ARGV[5]), tonumber(ARGV[6])
local seq = tonumber(ARGV[7])
local LIVE, GRACE, GAP, ROTATE = 5000, 2000, 1500, 30000

local function int(v) return string.format('%.0f', v) end

local raw = redis.call('HGETALL', key)
local nodes, last, grace = {}, nil, 0
for i = 1, #raw, 2 do
  local f, v = raw[i], raw[i + 1]
  if f == 'last' then last = math.min(tonumber(v), now)
  elseif f == 'grace' then grace = math.min(tonumber(v), now + GRACE)
  else
    local h, n, d, s, e = string.match(v, '^([^|]*)|([^|]*)|([^|]*)|([^|]*)|([^|]*)$')
    e = tonumber(e)
    nodes[f] = { held = tonumber(h), need = tonumber(n), demand = tonumber(d), dstr = d,
                 seq = tonumber(s), exp = math.min(e, now + LIVE), was = e }
  end
end

local opened = 0
if not last or now - last > GAP then
  opened, grace = 1, now + GRACE
  for _, n in pairs(nodes) do n.exp = now + LIVE end
end

if nodes[me] and nodes[me].exp >= now and seq <= nodes[me].seq then
  return { 0, int(nodes[me].seq) }
end

nodes[me] = { held = held, need = need, demand = demand, dstr = ARGV[6], seq = seq, exp = now + LIVE }

local ids, dead, sum = {}, {}, 0
for id, n in pairs(nodes) do
  if n.exp < now then dead[#dead + 1] = id
  else ids[#ids + 1] = id; sum = sum + n.held end
end
for _, id in ipairs(dead) do redis.call('HDEL', key, id); nodes[id] = nil end

local room = math.max(0, N - sum)
local g, lease = 0, held
if now < grace then
  g = math.min(math.max(0, fallback - held), room)
else
  table.sort(ids)
  local count = #ids
  local shift = math.floor(now / ROTATE) % count
  local order = {}
  for i = 1, count do order[i] = nodes[ids[(i - 1 + shift) % count + 1]]; order[i].a = 0 end

  local budget = N
  -- Same result as handing out one slot at a time to the node that has least.
  local function fill(cap)
    local function cost(level)
      local c = 0
      for i, n in ipairs(order) do
        local to = math.min(cap[i], level)
        if to > n.a then c = c + to - n.a end
      end
      return c
    end
    local all = cost(N)
    if all <= budget then  -- enough for everyone: no level to look for
      budget = budget - all
      for i, n in ipairs(order) do n.a = math.max(n.a, cap[i]) end
      return
    end
    local lo, hi = 0, N
    while lo < hi do
      local mid = math.ceil((lo + hi) / 2)
      if cost(mid) <= budget then lo = mid else hi = mid - 1 end
    end
    budget = budget - cost(lo)
    for i, n in ipairs(order) do n.a = math.max(n.a, math.min(cap[i], lo)) end
    for i, n in ipairs(order) do
      if budget == 0 then break end
      if n.a == lo and cap[i] > lo then n.a = n.a + 1; budget = budget - 1 end
    end
  end
  local needs, demands = {}, {}
  for i, n in ipairs(order) do needs[i], demands[i] = math.min(N, n.need), math.min(N, math.ceil(n.demand)) end
  fill(needs)
  fill(demands)

  local target = nodes[me].a + math.floor(budget / count)
  if target < held then lease = target
  else g = math.min(target - held, room) end
end
if g > 0 then lease = held + g; nodes[me].held = lease end

local function entry(n)
  return int(n.held) .. '|' .. int(n.need) .. '|' .. n.dstr .. '|' .. int(n.seq) .. '|' .. int(n.exp)
end
-- Of another node only the expiry can change here, and only after a gap or a clock that stepped back.
local set = { me, entry(nodes[me]) }
for id, n in pairs(nodes) do
  if id ~= me and n.exp ~= n.was then set[#set + 1] = id; set[#set + 1] = entry(n) end
end
set[#set + 1] = 'last'; set[#set + 1] = int(now)
set[#set + 1] = 'grace'; set[#set + 1] = int(grace)
for i = 1, #set, 1000 do redis.call('HSET', key, unpack(set, i, math.min(i + 999, #set))) end
redis.call('EXPIRE', key, 3600)
return { 1, int(seq), int(lease), #ids, opened }
]==]

return { source = SOURCE, sha = require("resty.string").to_hex(ngx.sha1_bin(SOURCE)) }
