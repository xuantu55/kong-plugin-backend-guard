"""First end-to-end check of the plugin. usage: smoke.py [case ...]"""
import json, sys, time, traceback, urllib.error, urllib.request
from concurrent.futures import ThreadPoolExecutor
from rig import Rig

NODE = {"limit": 2, "limit_scope": "node"}
SHARED = {"limit": 4, "limit_scope": "cluster", "hold_timeout": 0, "fallback_limit": 1, "redis": {"mode": "standalone", "host": "redis"}}


def eq(got, want, what):
    if got != want:
        raise AssertionError(f"{what}: got {got}, want {want}")


def get(rig, kong):
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{rig.port(kong, 8000)}/", timeout=5) as r:
            return r.status, dict(r.headers), r.read()
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read()


def node():
    with Rig() as r:
        r.kong("k1", r.config(NODE))
        x = r.load([(0, 1000, "k1")] * 3)
        eq(x.count(), {200: 2, 429: 1}, "status"); eq(x.problems(2), [], "problems")
        eq(r.load([(0, 100, "k1")] * 2).count(), {200: 2}, "slots come back")
        busy = r.config({**NODE, "limit": 1, "retry_after": 3})
        r.kong("k2", busy)
        body = []
        r.load([(0, 1500, "k2")], during=lambda start: (time.sleep(max(0, start + 0.5 - time.time())), body.append(get(r, "k2"))))
        status, headers, raw = body[0]
        doc = json.loads(raw); after = doc["retry"]["after_seconds"]
        eq((status, doc["schema_version"], doc["source"], doc["status"], doc["reason"]), (429, 2, "backend-guard", "busy", "capacity"), "body")
        eq(3 <= after <= 6 and headers["Retry-After"] == str(-int(-after // 1)), True, f"retry {after} {headers.get('Retry-After')}")


def hold():
    with Rig() as r:
        r.kong("k1", r.config({**NODE, "limit": 1, "hold_timeout": 1}))
        x = r.load([(0, 300, "k1"), (0.05, 300, "k1")])
        eq(x.count(), {200: 2}, "the second waits"); eq(x.problems(1), [], "problems")
        x = r.load([(0, 2500, "k1"), (0.05, 300, "k1")])
        eq(x.count(), {200: 1, 429: 1}, "the wait ends")
        waited = [b - a for a, b, s in x.client.values() if s == 429][0]
        eq(0.95 < waited < 1.2, True, f"waited {waited}")


def cluster():
    with Rig() as r:
        r.redis()
        for k in ("k1", "k2"):
            r.kong(k, r.config(SHARED))
        time.sleep(4)
        x = r.load([(0, 1000, k) for k in ("k1", "k2")] * 4)
        c = x.count()
        eq(x.problems(4), [], "problems"); eq(c.get(200, 0) + c.get(429, 0), 8, "status")
        # Demand is now known to Redis, so an even load gets every slot.
        x = r.load([(i * 0.05, 200, f"k{i % 2 + 1}") for i in range(120)])
        eq(x.problems(4), [], "problems"); eq(x.peak(), 4, "all four slots are used")


def comes_back():
    """One slot is free. A client that is refused and does what Retry-After says gets it, also when each node is busy."""
    with Rig() as r:
        r.redis()
        for k in ("k1", "k2"):
            r.kong(k, r.config({**SHARED, "limit": 8}))
        time.sleep(4)
        long = [(0.8 * i, 14000 - 800 * i, f"k{i % 2 + 1}") for i in range(7)]  # 4 on k1, 3 on k2
        x = r.load(long + [(8, 50, "k2"), (10, 50, "k2")])
        status = [x.client[f"r1-{i}"][2] for i in range(9)]
        eq(status[:7], [200] * 7, "the long requests"); eq(status[7:], [429, 200], "the client"); eq(x.problems(8), [], "problems")


def redis_down():
    with Rig() as r:
        for k in ("k1", "k2"):
            r.kong(k, r.config(SHARED))
        time.sleep(2)
        x = r.load([(0, 1000, "k1"), (0, 1000, "k2")] * 3)
        eq(x.count(), {200: 2, 429: 4}, "one slot each"); eq(x.problems(2), [], "problems")
        slow = max(b - a for a, b, s in x.client.values() if s == 429)
        eq(slow < 0.1, True, f"429 took {slow}")


def dry_run():
    with Rig() as r:
        r.kong("k1", r.config({**NODE, "limit": 1, "enforce": False}))
        eq(r.load([(0, 500, "k1")] * 3).count(), {200: 3}, "status")


def no_dict():
    with Rig() as r:
        r.kong("k1", r.config(NODE), shm=None)
        status, _, raw = get(r, "k1")
        eq((status, json.loads(raw)["reason"]), (503, "guard_unavailable"), "enforced")
        r.kong("k2", r.config({**NODE, "enforce": False}), shm=None)
        eq(get(r, "k2")[0], 200, "dry-run")


def metric():
    with Rig() as r:
        r.kong("k1", r.config({**NODE, "group": "pay"}, plugins=[{"name": "prometheus"}]))
        r.load([(0, 100, "k1")] * 5)
        time.sleep(2.5)
        m = r.metrics("k1")
        eq(m.get('inflight{pool="pay"}'), 0, "inflight"); eq(m.get('rejected_total{pool="pay"}'), 3, "rejected")
        eq(m.get('lease{pool="pay"}'), 2, "lease"); eq("dict_free_bytes" in m, True, "dict_free_bytes")


CASES = {f.__name__: f for f in (node, hold, cluster, comes_back, redis_down, dry_run, no_dict, metric)}


def one(name):
    try:
        CASES[name]()
        return name, None
    except Exception:
        return name, traceback.format_exc()


if __name__ == "__main__":
    with ThreadPoolExecutor(4) as pool:
        results = list(pool.map(one, sys.argv[1:] or CASES))
    for name, err in results:
        print("ok  " if not err else "FAIL", name, "" if not err else "\n" + err)
    sys.exit(any(e for _, e in results))
