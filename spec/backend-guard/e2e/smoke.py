"""First end-to-end check of the plugin. usage: smoke.py [case ...]"""
import json, socket, subprocess, sys, time, traceback, urllib.error, urllib.request
from concurrent.futures import ThreadPoolExecutor
from rig import Rig

NODE = {"limit": 2, "limit_scope": "node"}
SHARED = {"limit": 4, "limit_scope": "cluster", "hold_timeout": 0, "fallback_limit": 1, "redis": {"mode": "standalone", "host": "redis"}}


def eq(got, want, what):
    if got != want:
        raise AssertionError(f"{what}: got {got}, want {want}")


def get(rig, kong, path="/"):
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{rig.port(kong, 8000)}{path}", timeout=5) as r:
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
        s = upload(r, "k1", "Content-Length: 10", "abc"); s.settimeout(2)
        eq(int(s.recv(4096).split()[1]), 503, "at once, not after the body"); s.close()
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


def upload(rig, kong, head, part, path="/", ms=0):
    """A client that sends the head of a POST and only a part of the body."""
    s = socket.create_connection(("127.0.0.1", rig.port(kong, 8000)), timeout=5)
    s.sendall(f"POST {path} HTTP/1.1\r\nHost: x\r\nx-id: up\r\nx-ms: {ms}\r\n{head}\r\n\r\n{part}".encode())
    time.sleep(0.5)
    return s


def slow_upload():
    """A request takes its slot only when its whole body is here, as nginx sends it to the backend only then."""
    with Rig() as r:
        c = r.config({**NODE, "limit": 1, "group": "g"})
        c["services"][0]["routes"].append({"name": "stream", "paths": ["/stream"], "request_buffering": False})
        r.kong("k1", c)
        three = lambda: [get(r, "k1")[0] for _ in range(3)]
        for head, part, rest in (("Content-Length: 10", "abc", "defghij"), ("Transfer-Encoding: chunked", "3\r\nabc\r\n", "0\r\n\r\n")):
            s = upload(r, "k1", head, part, ms=1500)
            eq(three(), [200] * 3, f"{head}: others while the body is on its way")
            s.sendall(rest.encode()); time.sleep(0.5)
            eq(three(), [429] * 3, f"{head}: others while the backend works on it")
            eq(int(s.recv(4096).split()[1]), 200, f"{head}: the upload"); s.close()
        s = upload(r, "k1", "Content-Length: 10", "abc"); s.close(); time.sleep(0.5)
        eq(three(), [200] * 3, "after a client left in the middle of its body")
        s = upload(r, "k1", "Content-Length: 10", "abc", path="/stream")
        eq(three(), [429] * 3, "without request buffering the backend gets the body as it comes, so it counts at once")
        s.close(); time.sleep(0.5)
        eq(three(), [200] * 3, "the slot comes back")


def upload_config():
    """The config changes while a body is on its way: the request follows the new one. /two is a second plugin in the same group."""
    with Rig() as r:
        def config(guard, two={}):
            c = r.config(guard)
            two = {**r.config({**NODE, "limit": 1, "group": "g", **two})["services"][0], "name": "s2", "routes": [{"name": "r2", "paths": ["/two"]}]}
            return {**c, "services": [*c["services"], two]}

        def push(c):
            urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{r.port('k1', 8001)}/config", json.dumps(c).encode(),
                                                          {"Content-Type": "application/json"}), timeout=10).read()
            time.sleep(3)

        def status(path): return get(r, "k1", path)[0]

        G = {**NODE, "limit": 1, "group": "g"}
        # before, after, may /two get in while the backend works on the upload?
        for what, old, new, two in (("another pool", {**G, "group": "other"}, G, 429), ("no plugin", G, None, 200)):
            if what == "another pool": r.kong("k1", config(old))
            else: push(config(old))
            s = upload(r, "k1", "Content-Length: 10", "abc", ms=1500); push(config(new))
            s.sendall(b"defghij"); time.sleep(0.5)
            eq(status("/two"), two, f"{what}: the other plugin of the group")
            eq(int(s.recv(4096).split()[1]), 200, f"{what}: the upload"); s.close(); time.sleep(0.3)
            eq(status("/two"), 200, f"{what}: the slot is free again")
        push(config({**G, "enforce": False}))
        s = upload(r, "k1", "Content-Length: 10", "abc")
        busy = upload(r, "k1", "Content-Length: 1", "x", path="/two", ms=8000); push(config(G))
        s.sendall(b"defghij")
        eq(int(s.recv(4096).split()[1]), 429, "enforce was turned on during the upload"); s.close(); busy.close()


def http2_upload():
    """HTTP/2 without Content-Length waits for the body too. gRPC does not: its backend gets the body as it comes."""
    with Rig() as r:
        c = r.config({**NODE, "limit": 1, "group": "g"})
        c["services"].append({"name": "grpc", "url": f"grpc://{r.backend_ip}:9001", "retries": 0, "plugins": [{"name": "backend-guard", "config": {**NODE, "limit": 1}}],
                              "routes": [{"name": "grpc", "paths": ["/grpc"], "protocols": ["grpc"]}]})
        r.kong("k1", c, env={"KONG_PROXY_LISTEN": "0.0.0.0:8000 http2"})
        for path, head, others in (("/", [], "200"), ("/grpc/a", ["-H", "content-type: application/grpc", "-H", "te: trailers"], "429")):
            curl = ["curl", "-s", "-m", "8", "-o", "/dev/null", "-w", "%{http_code}", "--http2-prior-knowledge", "-X", "POST", *head,
                    f"http://127.0.0.1:{r.port('k1', 8000)}{path}"]
            slow = subprocess.Popen([*curl, "-H", "x-ms: 3000", "-T", "-"], stdin=subprocess.PIPE, stdout=subprocess.PIPE)
            three = lambda: [subprocess.run(curl, capture_output=True, text=True).stdout for _ in range(3)]
            slow.stdin.write(b"abc"); slow.stdin.flush(); time.sleep(1)
            eq(three(), [others] * 3, f"{path}: others while the body is on its way")
            slow.stdin.write(b"defghij"); slow.stdin.close(); time.sleep(0.5)
            eq(three(), ["429"] * 3, f"{path}: others while the backend works on it")
            eq(slow.stdout.read(), b"200", f"{path}: the upload"); slow.wait()


def no_library():
    """Redis Cluster without its Lua library: one clear error in the log, and each node goes on with fallback_limit."""
    with Rig() as r:
        redis = {"mode": "cluster", "cluster_nodes": [{"host": "127.0.0.1", "port": 7000}]}
        r.kong("k1", r.config({**SHARED, "redis": redis, "group": "g"}, plugins=[{"name": "prometheus"}]), env={"KONG_LUA_PACKAGE_PATH": "/w/?.lua;;"})
        time.sleep(4)
        lines = [x for x in r.logs("k1").splitlines() if "[error]" in x and "kong-redis-cluster" in x and "pool g" in x]
        eq(len(lines), 1, "errors that name the pool and the library"); eq("fallback_limit" in lines[0], True, lines[0])
        eq(r.load([(0, 500, "k1")] * 3).count(), {200: 1, 429: 2}, "fallback_limit")
        eq(r.metrics("k1").get('never_synced{pool="g"}'), 1, "never_synced")


CASES = {f.__name__: f for f in (node, hold, cluster, comes_back, redis_down, dry_run, no_dict, metric, slow_upload, upload_config, http2_upload, no_library)}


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
