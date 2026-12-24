"""T9: 500 cluster-scope pools on 12 nodes sharing one Redis, plain and with 12 ms round trip.
usage: t9.py [--seconds N] [--runs N] [case ...]"""
import subprocess, sys, time
from concurrent.futures import ThreadPoolExecutor
from rig import KONG, Rig, eq, main, sh

NODES, POOLS, WARM, MAX_GAP, LEAD, DELAY_MS = 12, 500, 5, 1.5, 15, 12
# Each direction waits DELAY_MS / 2 per chunk, so a round trip adds DELAY_MS. Chunks keep their order and spacing.
PROXY = """worker_processes 1;
error_log /dev/stderr warn;
pid /tmp/slow.pid;
events { worker_connections 1024; }
stream {
  lua_socket_log_errors off;
  server {
    listen 6379;
    content_by_lua_block {
      local sem, D = require "ngx.semaphore", %f
      local down, up = ngx.req.socket(), ngx.socket.tcp()
      assert(up:connect("%s", 6379))
      local function pump(from, to)
        local q, head, tail, sm = {}, 1, 0, sem.new()
        ngx.thread.spawn(function()
          while true do
            local data = from:receiveany(65536)
            ngx.update_time()
            tail = tail + 1
            q[tail] = data and { ngx.now() + D, data } or false
            sm:post()
            if not data then return end
          end
        end)
        return ngx.thread.spawn(function()
          while true do
            sm:wait(60)
            local it = q[head]
            if it ~= nil then
              q[head], head = nil, head + 1
              if not it then return end
              ngx.update_time()
              if it[1] > ngx.now() then ngx.sleep(it[1] - ngx.now()) end
              if not to:send(it[2]) then return end
            end
          end
        end)
      end
      ngx.thread.wait(pump(down, up), pump(up, down))
      up:close()
    }
  }
}
"""


def option(name, default):
    for i, a in enumerate(sys.argv):
        if a == name or a.startswith(name + "="):
            v = int(a.split("=")[1] if "=" in a else sys.argv[i + 1])
            del sys.argv[i:i + (1 if "=" in a else 2)]
            return v
    return default


def ip(r, name):
    return sh("docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", f"{r.id}-{name}")


def info(r, section):
    out = {}
    for l in r.exec("redis", "redis-cli", "info", section).splitlines():
        if ":" in l:
            k, v = l.split(":", 1)
            out[k] = v
    return out


def snapshot(r):
    t = time.time()
    c, s = info(r, "cpu"), info(r, "stats")
    return t, float(c["used_cpu_sys"]) + float(c["used_cpu_user"]), int(s["total_commands_processed"])


def sleep_until(t):
    time.sleep(max(0, t - time.time()))


def read(r, node):
    """(good syncs per pool, recovery at the warm-up end, recovery at the end) of one node."""
    syncs, r0, r1 = {}, {}, {}
    for l in (r.dir / f"n{node}" / "out").read_text().split("\n"):
        if l:
            tag, i, v = l.split()
            if tag == "S":
                syncs.setdefault(int(i), []).append(float(v))
            else:
                (r0 if tag == "R0" else r1)[int(i)] = int(v)
    return syncs, r0, r1


def once(kind, seconds):
    with Rig() as r:
        r.redis()
        host = ip(r, "redis")
        if kind == "slow":
            (r.dir / "slow.conf").write_text(PROXY % (DELAY_MS / 2000, host))
            r.run("slow", KONG, "nginx", "-p", "/tmp", "-c", "/rig/slow.conf", "-g", "daemon off;")
            time.sleep(1)
            host = ip(r, "slow")
        start = time.time() + LEAD
        names = [f"n{i}" for i in range(1, NODES + 1)]
        for n in names:
            r.log_dir(n)

        def up(i):
            r.run(names[i - 1], KONG, "resty", "--shdict", "guard 20m", "--shdict", "kong_locks 1m", "-I", "/w", "-I", "/w/spec/backend-guard/vendor",
                  "/w/spec/backend-guard/e2e/t9.lua", f"node{i}", host, f"{start:.3f}", str(seconds), "/logs/out", str(POOLS))
        with ThreadPoolExecutor(NODES) as ex:
            list(ex.map(up, range(1, NODES + 1)))

        sleep_until(start + WARM)
        a = snapshot(r)
        sleep_until(start + seconds)
        b = snapshot(r)
        codes = [sh("docker", "wait", f"{r.id}-{n}") for n in names]
        late = [n for n, c in zip(names, codes) if c != "0"]
        if late:
            raise RuntimeError(f"{late[0]} exited {codes[names.index(late[0])]} (3 = set-up too slow, this run proves nothing):\n" + r.logs(late[0])[-1500:])

        worst, grew, syncs = (0.0, ""), [], 0
        lo, hi = start + WARM, start + seconds
        for i in range(1, NODES + 1):
            got, r0, r1 = read(r, i)
            for p in range(1, POOLS + 1):
                ts = sorted(got.get(p, []))
                before = [t for t in ts if t <= lo]
                marks = [before[-1] if before else lo] + [t for t in ts if lo < t <= hi] + [hi]
                syncs += len(marks) - 2
                gap = max(y - x for x, y in zip(marks, marks[1:]))
                if gap > worst[0]:
                    worst = (gap, f"n{i} pool {p}")
                if r1.get(p, 0) > r0.get(p, 0):
                    grew.append(f"n{i} pool {p}: {r0.get(p, 0)} -> {r1[p]}")
        dt = b[0] - a[0]
        note = (f"max gap {worst[0]:.2f} s ({worst[1]}), {syncs / (NODES * POOLS * (hi - lo)):.2f} syncs/pool/s, "
                f"redis cpu {(b[1] - a[1]) / dt:.0%}, {(b[2] - a[2]) / dt:.0f} cmds/s, recovery grew in {len(grew)} pools")
        bad = []
        if worst[0] > MAX_GAP:
            bad.append(f"gap {worst[0]:.2f} s > {MAX_GAP} s at {worst[1]}")
        if grew:
            bad.append(f"recovery grew after second {WARM}: {grew[:3]}")
        if bad:
            raise AssertionError("; ".join(bad) + " | " + note)
        return note


def case(kind, seconds, runs):
    def run():
        notes, bad = [], []
        for n in range(1, runs + 1):
            try:
                notes.append(f"run {n}: {once(kind, seconds)}")
            except AssertionError as e:
                bad.append(f"run {n}: {e}")
        if bad:
            raise AssertionError("\n".join(bad))
        return "; ".join(notes)
    return run


if __name__ == "__main__":
    seconds, runs = option("--seconds", 60), option("--runs", 3)
    eq(seconds > WARM + 1, True, "--seconds")
    # One at a time: 12 Lua processes and Redis share the machine.
    main({k: case(k, seconds, runs) for k in ("plain", "slow")}, together=1)
