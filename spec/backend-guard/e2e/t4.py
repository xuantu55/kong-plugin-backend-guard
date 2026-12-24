"""T4: one Kong, limit_scope=node. usage: t4.py [case ...]"""
import socket, time, urllib.error, urllib.request
from rig import Rig, eq, main, poisson

LIMIT = 20
GUARD = {"limit": LIMIT, "limit_scope": "node"}
PROM = [{"name": "prometheus"}]


def start(r, guard={}, **service):
    r.kong("k1", r.config({**GUARD, "group": "g", **guard}, service=service, plugins=PROM), workers=4)


def settled(r):
    """Every slot is back, and no more than the limit: a leak gives fewer than 20, a lost count gives more."""
    x = r.load([(0, 400, "k1")] * 60)
    eq(x.count(), {200: LIMIT, 429: 60 - LIMIT}, "status after the case")
    eq(x.problems(LIMIT), [], "problems after the case")
    eq(x.peak(), LIMIT, "peak after the case")
    time.sleep(1.5)
    eq(r.metrics("k1").get('inflight{pool="g"}'), 0, "inflight after the case")


def overload():
    with Rig() as r:
        start(r)
        x = r.load(poisson(300, 10, 200, "k1"))
        eq(x.problems(LIMIT), [], "problems")
        eq(x.peak(), LIMIT, "peak")
        settled(r)
        return x.count()


def hold():
    with Rig() as r:
        start(r, {"hold_timeout": 1})
        x = r.load(poisson(70, 10, 200, "k1"))
        eq(set(x.count()), {200}, "status")
        eq(x.problems(LIMIT), [], "problems")
        r.load([(0, 1500, "k1")] * 60)  # 40 wait for 1 s and give up
        time.sleep(1)
        m = r.metrics("k1")
        eq(m.get('waiting{pool="g"}'), 0, "waiting")
        return x.count()


def hold_max_default():
    """Without hold_max, 4 x limit requests may wait on a node. The others get their 429 at once."""
    with Rig() as r:
        start(r, {"limit": 2, "hold_timeout": 1})
        x = r.load([(0, 2000, "k1")] * 2 + [(0.3, 2000, "k1")] * 28)
        eq(x.count(), {200: 2, 429: 28}, "status")
        took = [done - sent for sent, done, status in x.client.values() if status == 429]
        n = (sum(t < 0.5 for t in took), sum(t >= 0.9 for t in took))
        eq(n, (20, 8), "429 at once, 429 after the wait")
        return f"{n[1]} waited"


def dry_run():
    with Rig() as r:
        start(r, {"enforce": False})
        x = r.load(poisson(200, 10, 200, "k1"))
        eq(set(x.count()), {200}, "status")
        eq(x.problems(len(x.client)), [], "problems")
        eq(x.peak() > LIMIT, True, "the case went over the limit")
        time.sleep(1.5)
        m = r.metrics("k1")
        eq(m.get('would_reject_total{pool="g"}', 0) > 0, True, "would_reject")
        eq((m.get('inflight{pool="g"}'), m.get('over_inflight{pool="g"}')), (0, 0), "all counts are back")


def full_dict():
    n = 150
    for enforce in (True, False):
        with Rig() as r:
            guard = {**GUARD, "enforce": enforce}
            routes = [{"name": f"r{i}", "paths": [f"/p{i}/"], "plugins": [{"name": "backend-guard", "config": {**guard, "group": f"g{i}"}}]} for i in range(n)]
            r.kong("k1", r.config(None, service={"routes": routes}), workers=4, shm="kong_backend_guard 48k")
            port, got = r.port("k1", 8000), {}
            for _ in range(2):
                for i in range(n):
                    try:
                        s = urllib.request.urlopen(f"http://127.0.0.1:{port}/p{i}/", timeout=5).status
                    except urllib.error.HTTPError as e:
                        s = e.code
                    got[s] = got.get(s, 0) + 1
            eq(set(got), {200, 503} if enforce else {200}, f"status with enforce={enforce}")


def websocket():
    with Rig() as r:
        start(r)
        r.load([(0, 10, "k1")] * 4)
        port, socks, codes = r.port("k1", 8000), [], {}
        for i in range(25):
            s = socket.create_connection(("127.0.0.1", port), timeout=5)
            s.sendall((f"GET /ws HTTP/1.1\r\nHost: x\r\nx-id: ws{i}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n"
                       "Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n").encode())
            code = int(s.recv(4096).split()[1])
            codes[code] = codes.get(code, 0) + 1
            socks.append(s)
        eq(codes, {101: LIMIT, 429: 5}, "handshakes")
        time.sleep(5)
        x = r.load([(0, 10, "k1")] * 5)
        eq(x.count(), {429: 5}, "open sockets keep their slots")
        for s in socks:
            s.close()
        time.sleep(0.5)
        settled(r)


def client_leaves():
    with Rig() as r:
        start(r)
        quit = [(0, 3000, "k1", 200)] * LIMIT
        x = r.load(quit + [(0.6, 300, "k1")] * LIMIT)
        first = {i: "gave_up" for i, (_, _, s) in x.client.items() if int(i.split("-")[1]) < LIMIT}
        eq(x.problems(LIMIT, first), [], "problems")
        eq(x.count(), {"gave_up": LIMIT, 200: LIMIT}, "the slots are free for the next ones")
        time.sleep(1.5)
        eq(r.metrics("k1").get('aborted_total{pool="g"}'), LIMIT, "aborted")
        settled(r)


def leaves_while_waiting():
    with Rig() as r:
        start(r, {"hold_timeout": 3})
        x = r.load([(0, 2000, "k1")] * LIMIT + [(0.2, 100, "k1", 300)] * LIMIT)
        late = {i: "gave_up" for i in x.client if int(i.split("-")[1]) >= LIMIT}
        eq({i: s for i, (_, _, s) in x.client.items() if i in late}, late, "they left")
        time.sleep(2.5)
        m = r.metrics("k1")
        eq((m.get('waiting{pool="g"}'), m.get('inflight{pool="g"}')), (0, 0), "nothing is left behind")


def upstream_timeout():
    with Rig() as r:
        start(r, read_timeout=1000)
        x = r.load([(0, 3000, "k1")] * LIMIT + [(1.5, 300, "k1")] * LIMIT)
        slow = {i: 504 for i in x.client if int(i.split("-")[1]) < LIMIT}
        eq(x.problems(LIMIT, slow), [], "problems")
        eq(x.count(), {504: LIMIT, 200: LIMIT}, "status")
        settled(r)


if __name__ == "__main__":
    main({f.__name__: f for f in (overload, hold, hold_max_default, dry_run, full_dict, websocket, client_leaves, leaves_while_waiting, upstream_timeout)})
