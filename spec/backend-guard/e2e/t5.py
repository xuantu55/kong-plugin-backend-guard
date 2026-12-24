"""T5: a worker is killed, Kong reloads, the limit changes, all under load. usage: t5.py [case ...]"""
import json, subprocess, time, urllib.request
from rig import Rig, eq, main, poisson
import score

LIMIT, AT, RATE, SECONDS, MS = 20, 5, 80, 20, 500
NODE = {"limit": LIMIT, "limit_scope": "node", "group": "g"}
CLUSTER = {"limit": LIMIT, "limit_scope": "cluster", "group": "g", "hold_timeout": 0,
           "redis": {"mode": "standalone", "host": "redis"}}
# Each worker reads its own sync token from an upvalue of the handler
# and /who is asked until all workers have answered: the owner is the one whose token equals "own".
WHO = """return function()
  local out = { pid = ngx.worker.pid(), own = ngx.shared.kong_backend_guard:get("own") }
  local h = package.loaded["kong.plugins.backend-guard.handler"]
  for i = 1, 60 do
    local k, v = debug.getupvalue(h.access, i)
    if not k then break end
    if k == "W" and v.sync then out.sync = v.sync.token end
  end
  return kong.response.exit(200, out)
end"""


def config(r, guard):
    c = r.config(guard)
    c["services"].append({"name": "who", "url": "http://127.0.0.1:9", "routes": [{"name": "who", "paths": ["/who"]}],
                          "plugins": [{"name": "pre-function", "config": {"access": [WHO]}}]})
    return c


def workers(r, name, n=4):
    """(pid holding the sync lock, the other pids)"""
    port, seen = r.port(name, 8000), {}
    for _ in range(300):
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/who", timeout=3) as f:
            d = json.load(f)
        seen[d["pid"]] = d
        if len(seen) == n:
            owner = [p for p, d in seen.items() if d.get("sync") and d["sync"] == d.get("own")]
            if len(owner) == 1:
                return owner[0], sorted(set(seen) - set(owner))
    raise RuntimeError(f"cannot tell which worker holds the lock: {seen}")


KILL = r"""use strict; use Time::HiRes "time"; my $pid = shift;
sub look { opendir(my $d, "/proc/$pid/fd") or return 0; my @f = readdir $d; closedir $d; return @f > 2 }
look() or exit 3; my $t = my $last = time; kill(9, $pid) or exit 4;
while (1) { my $now = time; look() or last; $last = $now; $now < $t + 5 or exit 5 }
printf "%.6f %.6f\n", $t, $last"""


def kill(r, name, pid):
    """Kill -9; returns the time just before the kill and the last time when the worker surely still ran, both by
    the clock of the container. Linux takes the right to list /proc/<pid>/fd away at the start of the exit, and the
    worker accepts nothing after that. It closes the sockets some ms later. Every look takes its time first, so a
    late one makes the time too early, never too late. The looks are one process: a new one for each takes too long."""
    t, last = map(float, r.exec(name, "perl", "-e", KILL, str(pid)).split())
    return t, last


def spans(x):
    return [s for s in x.kong.values() if None not in s]


def close_killed(x, pid, t, closed):
    """The killed worker wrote no "E". Close the span at the kill only for that pid when the client saw
    the connection break then: not before the kill, and at most 50 ms after it. Returns id -> client status for `explained`. Any other open span stays a problem."""
    gone = {}
    for i, (a, b) in x.kong.items():
        if b is None and x.pids.get(i) == pid and x.client[i][2] in ("reset", "error") and t <= x.client[i][1] < t + 0.05:
            x.kong[i] = (a, t)
            gone[i] = x.client[i][2]
    # A request that the worker had accepted but not read yet: it reached no log, and broke with the others.
    # That includes one sent after the signal while the worker still ran. Nothing breaks before the kill.
    for i, (sent, done, status) in x.client.items():
        if status == "reset" and i not in x.kong and i not in x.backend and sent <= closed and t <= done < t + 0.05:
            gone[i] = status
    return gone


def events(sp):
    return sorted([(a, 1) for a, _ in sp] + [(b, -1) for _, b in sp])  # an end frees its slot before a start at the same t


def reach(sp, t0, n):
    """Seconds after t0 until n spans are open at once, or None."""
    now = 0
    for t, step in events(sp):
        now += step
        if t >= t0 and now >= n:
            return t - t0


def peak_from(sp, t0):
    """Most spans open at once at any instant from t0 on."""
    now = top = 0
    first = True
    for t, step in events(sp):
        if t >= t0 and first:
            top, first = now, False
        now += step
        if t >= t0:
            top = max(top, now)
    return top


def settled(r, limit, when, held=False):
    """Every slot is back and no more than the limit: a leak gives fewer, a lost count gives more."""
    x = r.load([(0, 400, "k1")] * 60)
    eq(x.count(), {200: 60} if held else {200: limit, 429: 60 - limit}, f"status {when}")  # held: all wait and get a slot
    eq(x.problems(limit), [], f"problems {when}")
    eq(x.peak(), limit, f"peak {when}")


def note(x):
    return f"peak {x.peak()}, rejected {x.count().get(429, 0) / len(x.client):.0%}"


def pause_until(t):
    time.sleep(max(0, t - time.time()))


def poll_last(r):
    """Every 0.1 s: "<time> <field last of the pool hash>" into last.txt, run inside the redis container."""
    keys = r.exec("redis", "redis-cli", "--scan", "--pattern", "backend-guard:*").split()
    eq(len(keys), 1, "pool hashes in redis")
    loop = f'while :; do echo "$(date +%s.%N) $(redis-cli HGET "{keys[0]}" last)"; sleep 0.1; done > /rig/last.txt'
    return subprocess.Popen(["docker", "exec", f"{r.id}-redis", "sh", "-c", loop], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def resumed(r, t):
    """Seconds from the kill t to the first sync after it, by the time that Redis wrote with it."""
    return score.write_after([l.split()[-1] for l in (r.dir / "last.txt").read_text().splitlines() if l.strip()], t)


def kill_case(guard, owner):
    with Rig() as r:
        poll = None
        try:
            if guard is CLUSTER:
                r.redis()
            r.kong("k1", config(r, guard), workers=4)
            time.sleep(5)  # the lease of a cluster pool grows after the 2 s grace
            settled(r, LIMIT, "before")
            if guard is CLUSTER:
                poll = poll_last(r)
            hit = {}

            def during(start):
                pause_until(start + AT - 0.2)
                holder, others = workers(r, "k1")
                hit["pid"] = holder if owner else others[0]
                hit["t"], hit["closed"] = kill(r, "k1", hit["pid"])

            x = r.load(poisson(RATE, SECONDS, MS, "k1"), during=during)
            gone = close_killed(x, hit["pid"], hit["t"], hit["closed"])
            eq(x.problems(LIMIT, gone), [], f"problems (pid {hit['pid']} killed at {hit['t']:.3f}, closed at {hit['closed']:.3f})")
            back = reach(spans(x), hit["t"], LIMIT)
            eq(back is not None and back <= 10, True, f"{LIMIT} at once again after {back} s")
            out = f"{note(x)}, {LIMIT} again after {back:.1f}s, {len(gone)} cut, it ran for {(hit['closed'] - hit['t']) * 1000:.1f} ms more"
            if poll:
                sync = resumed(r, hit["t"])
                eq(sync is not None and sync <= 2, True, f"sync ran again after {sync} s")
                out += f", sync again after {sync:.1f}s"
            time.sleep(2)
            settled(r, LIMIT, "after")
            return out
        finally:
            if poll:
                poll.terminate()


def kill_other():
    return kill_case(NODE, owner=False)


def kill_owner():
    return kill_case(CLUSTER, owner=True)


def reload():
    with Rig() as r:
        r.redis()
        r.kong("k1", config(r, CLUSTER), workers=4)
        time.sleep(5)
        settled(r, LIMIT, "before")

        def during(start):
            pause_until(start + AT)
            r.exec("redis", "redis-cli", "CLIENT", "PAUSE", "300", "ALL")
            r.exec("k1", "kong", "reload")

        x = r.load(poisson(RATE, SECONDS, MS, "k1"), during=during)
        eq({s: n for s, n in x.count().items() if str(s).startswith("5")}, {}, "5xx")
        eq(x.problems(LIMIT), [], "problems")
        eq(len(set(x.pids.values())) > 4, True, "new workers served requests after the reload")
        time.sleep(3)
        settled(r, LIMIT, "after")
        return note(x)


def new_limit_held():
    """Requests that wait for a slot when the limit falls must follow the new limit."""
    return new_limit({**NODE, "hold_timeout": 5, "hold_max": 1000})


def new_limit(guard=NODE):
    held = "hold_timeout" in guard
    with Rig() as r:
        r.kong("k1", config(r, guard), workers=4)
        settled(r, LIMIT, "before", held)
        port, at = r.port("k1", 8001), {}

        def during(start):
            pause_until(start + AT)
            body = json.dumps(config(r, {**guard, "limit": 10})).encode()
            at["t"] = time.time()
            urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{port}/config", body, {"Content-Type": "application/json"}), timeout=10).read()
            at["took"] = time.time() - at["t"]

        x = r.load(poisson(RATE, SECONDS, MS, "k1"), during=during)
        eq(x.problems(LIMIT), [], "problems")  # also: the peak of the whole run, so before the change, is <= 20
        after = peak_from(spans(x), at["t"] + 1)
        eq(after <= 10, True, f"peak {after} from 1 s after the change, want <= 10")
        time.sleep(2)
        settled(r, 10, "after", held)
        return f"{note(x)}, peak {after} from change+1s, POST took {at['took']:.2f}s"


if __name__ == "__main__":
    main({f.__name__: f for f in (kill_other, kill_owner, reload, new_limit, new_limit_held)})
