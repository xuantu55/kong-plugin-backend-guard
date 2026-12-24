"""Fuzz the pool script on a real Redis against a slot-by-slot reference.
usage: fuzz.py PORT SEED CALLS"""
import hashlib, heapq, math, pathlib, random, socket, sys, time
src = (pathlib.Path(__file__).parents[3] / "kong/plugins/backend-guard/script.lua").read_text().split("[==[\n", 1)[1].split("]==]", 1)[0]
CLOCK = "local t = redis.call('TIME')\nlocal now = t[1] * 1000 + math.floor(t[2] / 1000)\n"
assert src.count(CLOCK) == 1
TEST = src.replace(CLOCK, "local now = tonumber(ARGV[8])\n")

class R:
    def __init__(s, port):
        for left in range(50, -1, -1):  # Docker opens a published port a little after the container starts
            try: s.s = socket.create_connection(("127.0.0.1", port)); break
            except ConnectionRefusedError:
                if not left: raise
                time.sleep(0.1)
        s.f = s.s.makefile("rb")
    def __call__(s, *a):
        b = [str(x).encode() for x in a]
        s.s.sendall(b"*%d\r\n" % len(b) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in b)); return s.read()
    def read(s):
        l = s.f.readline(); k, v = l[:1], l[1:-2]
        if k == b"-": raise RuntimeError(v.decode())
        if k == b":": return int(v)
        if k == b"+": return v.decode()
        n = int(v)
        if k == b"*": return [s.read() for _ in range(n)]
        return None if n < 0 else s.f.read(n + 2)[:-2].decode()

def hand_out(order, a, caps, left):
    """One slot at a time to whoever has least; ties by order."""
    h = [(a[i], k, i) for k, i in enumerate(order) if a[i] < caps[i]]; heapq.heapify(h)
    while left and h:
        _, k, i = heapq.heappop(h); a[i] += 1; left -= 1
        if a[i] < caps[i]: heapq.heappush(h, (a[i], k, i))
    return left

class Ref:
    def __init__(s): s.n, s.last, s.grace = {}, None, 0
    def call(s, me, N, fb, held, need, demand, seq, now):
        # spec section 8, steps 0-7. n[id] = [held, need, demand, seq, expires]
        n = {k: v[:4] + [min(v[4], now + 5000)] for k, v in s.n.items()}
        last = None if s.last is None else min(s.last, now); grace = min(s.grace, now + 2000); opened = 0
        if last is None or now - last > 1500:
            opened, grace = 1, now + 2000
            for v in n.values(): v[4] = max(v[4], now + 5000)
        n = {k: v for k, v in n.items() if v[4] >= now}
        if me in n and seq <= n[me][3]: return [0, str(n[me][3])]
        n[me] = [held, need, demand, seq, now + 5000]
        tot = sum(v[0] for v in n.values()); room = max(0, N - tot); lease = held
        if now < grace: g = min(max(0, fb - held), room)
        else:
            ids = sorted(n); k = now // 30000 % len(ids); order = ids[k:] + ids[:k]; a = dict.fromkeys(ids, 0)
            left = hand_out(order, a, {i: min(N, n[i][1]) for i in ids}, N)
            left = hand_out(order, a, {i: min(N, math.ceil(n[i][2])) for i in ids}, left)
            target = a[me] + left // len(ids)
            if target < held: g, lease = 0, target
            else: g = min(target - held, room)
        if g > 0:
            assert tot < N and tot + g <= N
            lease = held + g; n[me][0] = lease
        s.n, s.last, s.grace = n, now, grace
        return [1, str(seq), str(lease), len(n), opened]
    def dump(s):
        d = {k: f"{v[0]}|{v[1]}|{v[2]}|{v[3]}|{v[4]}" for k, v in s.n.items()}
        if s.last is not None: d.update(last=str(s.last), grace=str(s.grace))
        return d

def main(port, seed, calls):
    r, rnd = R(port), random.Random(seed); sha = r("SCRIPT", "LOAD", TEST); done = 0; kinds = {}
    while done < calls:
        key = f"f:{{bg0}}:{seed}:{done}"; ref = Ref(); now = 1797988622861 + rnd.randrange(10**9)
        N = rnd.choice([1, 2, 3, 10, 50, 200, 1000, 10000, rnd.randint(1, 10000)])
        ids = [hashlib.md5(f"{seed}{done}{i}".encode()).hexdigest() for i in range(rnd.choice([1, 2, 3, 12, 32, rnd.randint(1, 32)]))]
        seqs = dict.fromkeys(ids, 0); lease = dict.fromkeys(ids, 0); fb = rnd.randint(0, min(N, rnd.choice([1, 1, 20])))
        for _ in range(rnd.randint(20, 200)):
            me = rnd.choice(ids); x = rnd.random()
            now += rnd.choice([0, 1, 10, 40, 100, 500]) if x < .96 else rnd.choice([1500, 1501, 2000, 5001, 7000, 31000, -1000, -60000])
            soon = [v[4] for v in ref.n.values() if 0 < v[4] - now <= 1500]
            if soon and rnd.random() < .05: now = min(soon) + rnd.randint(0, 1)  # land on the exact expiry edge
            if rnd.random() < .01: N = max(1, rnd.choice([N // 2, N * 2, N])); N = min(N, 10000); fb = min(fb, N)
            stale = rnd.random() < .04
            if not stale: seqs[me] += rnd.randint(1, 3)
            inflight = rnd.randint(0, max(0, lease[me])) if rnd.random() < .9 else rnd.randint(0, N)
            held = max(lease[me], inflight)
            need = inflight + rnd.choice([0, 0, 1, rnd.randint(0, 2 * N)])
            demand = rnd.choice([0, need, round(rnd.random() * N, 3), f"{rnd.random() * N:.6f}"])
            args = (me, N, fb, held, need, demand, seqs[me], now)
            want = ref.call(me, N, fb, held, need, float(demand), seqs[me], now)
            if want[0] == 1: ref.n[me][2] = demand if not isinstance(demand, str) else Raw(demand)
            got = r("EVALSHA", sha, 1, key, *args)
            assert got == want, (seed, done, args, got, want)
            f = r("HGETALL", key); f = dict(zip(f[::2], f[1::2])); assert f == ref.dump(), (seed, done, args, f, ref.dump())
            if want[0]: lease[me] = int(want[2])
            k = "stale" if not want[0] else "opened" if want[4] else "grace" if now < ref.grace else "down" if int(want[2]) < held else "grant" if int(want[2]) > held else "same"
            kinds[k] = kinds.get(k, 0) + 1; done += 1
        r("DEL", key)
    print(f"seed {seed}: {done} calls identical", kinds)
    # speed: SLOWLOG-free, server side time from commandstats
    for n, N in ((12, 10000), (32, 10000)):
        r("CONFIG", "RESETSTAT"); key = f"s:{{bg0}}:{n}"
        for i in range(2000): r("EVALSHA", sha, 1, key, f"node{i % n:02}", N, 1, 0, 700 + i % 97, 900 + i % 13, i + 1, 1797988622861 + i * 40)
        s = [l for l in r("INFO", "commandstats").split("\r\n") if l.startswith("cmdstat_evalsha")][0]
        us = float(s.split('usec_per_call=')[1].split(',')[0]); print(f"  {n} nodes N={N}: {us} us/call")
        assert n != 12 or us < 1000, "spec section 8: under 1 ms with 12 nodes"

class Raw(float):
    def __new__(c, s): o = float.__new__(c, s); o.s = s; return o
    def __format__(s, f): return s.s
if __name__ == "__main__": main(*map(int, sys.argv[1:]))
