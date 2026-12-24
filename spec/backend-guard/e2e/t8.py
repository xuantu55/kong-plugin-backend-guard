"""T8: Redis fails while 4 Kong nodes are overloaded. usage: t8.py [--seeds N] [case ...]"""
import calendar, shlex, subprocess, sys, threading, time, traceback
from types import SimpleNamespace
from rig import KONG, Rig, eq, main, poisson, sh
import score

LIMIT, FALLBACK, MS, RATE, SECONDS, AT = 50, 2, 200, 300, 25, 6
LONGER = {"cut": 35}  # k1 is back at second 21; the last 5 s must start well after that
KONGS = [f"k{i}" for i in range(1, 5)]
GUARD = {"limit": LIMIT, "limit_scope": "cluster", "hold_timeout": 0, "fallback_limit": FALLBACK, "group": "g"}
ADMIN, USER = "admin-pw", "guard-pw"
ACL = ["eval", "evalsha", "hset", "hgetall", "hdel", "expire", "time", "cluster", "info"]
TLS = ["--port", "0", "--tls-port", "6379", "--tls-cert-file", "/rig/tls/node.crt", "--tls-key-file", "/rig/tls/node.key",
       "--tls-ca-cert-file", "/rig/tls/ca.crt", "--tls-cluster", "yes", "--tls-replication", "yes", "--tls-auth-clients", "no",
       "--requirepass", ADMIN, "--masterauth", ADMIN]
# Runs in the replica of the killed primary: prints the time of the first `last` write after it was promoted.
# `L` is what replication left behind, so only a write by a Kong can be bigger.
POLL = """L=
while :; do
  if [ "$(redis-cli role | head -n1)" = master ]; then
    v=$(redis-cli hget KEY last)
    case $v in ''|*[!0-9]*) ;; *) if [ -z "$L" ]; then L=$v; elif [ "$v" -gt "$L" ]; then date +%s.%N; exit 0; fi ;; esac
  fi
  sleep 0.05
done"""
CERTS = ("set -e; cd /rig/tls; O=$(command -v openssl || ls /usr/local/kong/bin/openssl /usr/local/openresty/openssl3/bin/openssl | head -n1); "
         "$O req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.crt -days 2 -subj /CN=bg-ca; "
         "$O req -newkey rsa:2048 -nodes -keyout node.key -out node.csr -subj /CN=redis-tls; "
         "echo subjectAltName=DNS:redis-tls,DNS:localhost > san.cnf; "
         "$O x509 -req -in node.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out node.crt -days 2 -extfile san.cnf; chmod 644 *")


class Net(Rig):
    """Rig that also owns extra networks, removed at the end."""
    def __init__(self):
        super().__init__()
        self.nets = []

    def __exit__(self, kind, *_):
        super().__exit__(kind, *_)
        for n in self.nets:
            sh("docker", "network", "rm", n, check=False)


def ip(r, name):
    return sh("docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", f"{r.id}-{name}")


def epoch(iso):
    head, _, frac = iso.rstrip("Z").partition(".")
    return calendar.timegm(time.strptime(head, "%Y-%m-%dT%H:%M:%S")) + float("0." + (frac or "0"))


class Topo:
    def __init__(self, r, tls=False, net=None):
        self.r, self.tls, self.net, self.names, self.conf = r, tls, net, [], {}

    def cli(self, name, *a, check=True):
        pre = ["--tls", "--insecure", "-a", ADMIN, "--no-auth-warning"] if self.tls else []
        return self.r.exec(name, "redis-cli", *pre, *a, check=check)

    def start(self, name, *extra):
        cmd = ["redis-server", "--save", "", *extra]
        if self.net:  # Rig.run only knows the main network
            sh("docker", "run", "-d", "--label", f"rig={self.r.id}", "--network", self.net, "--network-alias", name,
               "--name", f"{self.r.id}-{name}", "-v", f"{self.r.dir}:/rig", "redis:7.2", *cmd)
        else:
            self.r.run(name, "redis:7.2", *cmd)
        for _ in range(150):
            if self.cli(name, "ping", check=False).endswith("PONG"):
                return
            time.sleep(0.1)
        raise RuntimeError(f"{name} did not start")

    def holder(self, tries=100):
        """(primary, key) of the pool's hash."""
        for _ in range(tries):
            for n in self.names:
                if self.cli(n, "role", check=False).split()[:1] != ["master"]:
                    continue
                keys = self.cli(n, "--scan", "--pattern", "backend-guard:*", check=False).split()
                if keys:
                    return n, next((k for k in keys if k.endswith(":g")), keys[0])
            time.sleep(0.1)
        raise RuntimeError("the pool never reached Redis")

    def hash(self, node, key):
        rows = self.cli(node, "hgetall", key, check=False).splitlines()
        return dict(zip(rows[::2], rows[1::2]))


def standalone(r, net=None):
    t = Topo(r, net=net)
    t.start("redis")
    t.names, t.conf = ["redis"], {"mode": "standalone", "host": ip(r, "redis")}
    return t


def cut_topo(r):
    net = f"{r.id}-r"
    sh("docker", "network", "create", "--label", f"rig={r.id}", net)
    r.nets.append(net)
    return standalone(r, net)


def certs(r):
    d = r.dir / "tls"
    d.mkdir()
    d.chmod(0o777)
    for image in (KONG, "redis:7.2"):  # whichever image has an openssl binary
        p = subprocess.run(["docker", "run", "--rm", "--label", f"rig={r.id}", "-v", f"{r.dir}:/rig", image, "sh", "-c", CERTS],
                           capture_output=True, text=True)
        if p.returncode == 0:
            break
    else:
        raise RuntimeError("cannot make certificates: " + p.stderr[-500:])


def cluster(r, primaries=3, replicas=0, tls=False, node_timeout=None):
    t = Topo(r, tls)
    extra = ["--cluster-enabled", "yes"] + (["--cluster-node-timeout", str(node_timeout)] if node_timeout else [])
    if tls:
        certs(r)
        extra += TLS
    t.names = [f"c{i + 1}" for i in range(primaries * (1 + replicas))]
    for n in t.names:
        t.start(n, *extra)
    ips = [ip(r, n) for n in t.names]
    if tls:
        for n in t.names:
            t.cli(n, "acl", "setuser", "guard", "on", ">" + USER, "~*", "-@all", *["+" + c for c in ACL])
    t.cli(t.names[0], "--cluster", "create", *[f"{i}:6379" for i in ips], *(["--cluster-replicas", str(replicas)] if replicas else []), "--cluster-yes")
    for n in t.names:
        for _ in range(300):
            repl = t.cli(n, "info", "replication", check=False)
            if ("cluster_state:ok" in t.cli(n, "cluster", "info", check=False) and f"cluster_known_nodes:{len(t.names)}" in t.cli(n, "cluster", "info", check=False)
                    and ("role:slave" not in repl or "master_link_status:up" in repl)):
                break
            time.sleep(0.1)
        else:
            raise RuntimeError(f"cluster not ready on {n}")
    t.conf = {"mode": "cluster", "cluster_nodes": [{"host": i, "port": 6379} for i in ips]}
    if tls:
        t.conf.update(username="guard", password=USER, ssl=True, ssl_verify=True, server_name="redis-tls")
    return t


def sentinel(r, tls=False):
    """One primary, one replica, three sentinels. With TLS, Kong gets users that may do only what the README lists."""
    t = Topo(r, tls)
    lines, extra, pre = ["port 26379"], [], []
    if tls:
        certs(r)
        extra, pre = TLS, ["--tls", "--insecure", "-a", ADMIN, "--no-auth-warning"]
        lines = ["port 0", "tls-port 26379", "tls-cert-file /rig/tls/node.crt", "tls-key-file /rig/tls/node.key",
                 "tls-ca-cert-file /rig/tls/ca.crt", "tls-replication yes", "tls-auth-clients no", f"requirepass {ADMIN}",
                 f"user watch on >{USER} -@all +sentinel|get-master-addr-by-name"]
    t.start("h1", *extra)
    main_ip = ip(r, "h1")
    t.start("h2", *extra, "--replicaof", main_ip, "6379")
    t.names = ["h1", "h2"]
    lines += [f"sentinel monitor main {main_ip} 6379 2", "sentinel down-after-milliseconds main 2000", "sentinel failover-timeout main 10000"]
    if tls:
        lines.append(f"sentinel auth-pass main {ADMIN}")
        for n in t.names:
            t.cli(n, "acl", "setuser", "guard", "on", ">" + USER, "~*", "-@all", *["+" + c for c in ACL if c not in ("cluster", "info")], "+role")
    names = ["s1", "s2", "s3"]
    for n in names:
        r.run(n, "redis:7.2", "sh", "-c", "printf '%s\\n' " + " ".join(map(shlex.quote, lines)) + " > /tmp/s.conf; exec redis-sentinel /tmp/s.conf")
    for n in names:
        for _ in range(300):
            rows = r.exec(n, "redis-cli", "-p", "26379", *pre, "sentinel", "master", "main", check=False).splitlines()
            seen = dict(zip(rows[::2], rows[1::2]))
            if (seen.get("num-slaves"), seen.get("num-other-sentinels")) == ("1", "2"):
                break
            time.sleep(0.1)
        else:
            raise RuntimeError(f"sentinel {n} not ready")
    t.conf = {"mode": "sentinel", "sentinel_master": "main", "sentinel_nodes": [{"host": ip(r, n), "port": 26379} for n in names]}
    if tls:
        t.conf.update(username="guard", password=USER, sentinel_username="watch", sentinel_password=USER, ssl=True, ssl_verify=True, server_name="redis-tls")
    return t


def boot(r, t):
    """Starts the 4 Kong nodes. With a second network (`cut`), also learns which Redis node id is which Kong."""
    cfg, ids = r.config({**GUARD, "redis": t.conf}), {}
    env = {"KONG_LUA_SSL_TRUSTED_CERTIFICATE": "/rig/tls/ca.crt"} if t.tls else {}
    for k in KONGS:
        r.kong(k, cfg, env=env, wait=False)
        if t.net:
            sh("docker", "network", "connect", t.net, f"{r.id}-{k}")
            r.wait_kong(k)
            r.load([(0, 10, k)])
            for _ in range(100):
                try:
                    node, key = t.holder(1)
                    new = set(t.hash(node, key)) - {"last", "grace", *ids.values()}
                except RuntimeError:
                    new = None
                if new:
                    ids[k] = new.pop()
                    break
                time.sleep(0.1)
            else:
                raise RuntimeError(f"{k} never showed up in Redis")
    for k in KONGS:
        r.wait_kong(k)
    return ids


# Incidents. Each gets the context `c` and runs at second AT of the load.
def shortfall(c):
    """Spec 10: without Redis a node may go up to FALLBACK, so only a lease below that adds to the limit.
    Under this load every lease is far above it. So nothing may be added at any moment, before, during or
    after the incident; a run where that is not so is no proof and fails."""
    held = [int(v.split("|")[0]) for f, v in c.t.hash(c.node, c.key).items() if f not in ("last", "grace")]
    eq(len(held), len(KONGS), "nodes in Redis")
    eq(sum(max(0, FALLBACK - h) for h in held), 0, "slots below the fallback")
    c.out["allow"] = LIMIT


def pause(ms):
    def hit(c):
        shortfall(c)
        c.t.cli("redis", "client", "pause", str(ms), "all")
    return hit


def flush(c):
    c.t.cli("redis", "flushall")


def script_flush(c):
    c.t.cli("redis", "script", "flush")


def kill(c):
    shortfall(c)
    sh("docker", "kill", f"{c.r.id}-{c.node}")


def failover(c):
    r, t = c.r, c.t
    rows = [l.split() for l in t.cli(next(n for n in t.names if n != c.node), "cluster", "nodes").splitlines()]
    master = next(x[0] for x in rows if x[1].split("@")[0] == ip(r, c.node) + ":6379")
    by_ip = {ip(r, n): n for n in t.names}
    promoted(c, next(by_ip[x[1].split(":")[0]] for x in rows if "slave" in x[2] and x[3] == master))


def sentinel_failover(c):
    promoted(c, next(n for n in c.t.names if n != c.node))


def promoted(c, replica):
    r = c.r
    kill(c)
    died = epoch(sh("docker", "inspect", "-f", "{{.State.FinishedAt}}", f"{r.id}-{c.node}"))
    first = sh("docker", "exec", f"{r.id}-{replica}", "timeout", "20", "sh", "-c", POLL.replace("KEY", shlex.quote(c.key)), check=False)
    c.out["failover"] = float(first) - died if first else None


def lease(c):
    return int(c.t.hash(c.node, c.key).get(c.ids["k1"], "0").split("|")[0])


SETTLE = 2  # s after a cut node is connected again: a try under way times out (0.5), the next one (1), its requests end (0.2)
DRAIN = 0.8  # s after its first write: the others report within 0.5 + one loop of 0.1, get less, and their requests end (0.2)


class Output:
    """The lines a command prints, all of them and in order, while it still runs. They come through a pipe that only this
    thread reads: in a file the command and the reader would share one position, and a look would lose lines."""
    def __init__(self, cmd):
        self.lines = []
        self.p = subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True, errors="replace")
        self.reader = threading.Thread(target=self.read, daemon=True)
        self.reader.start()

    def read(self):
        for l in self.p.stdout:
            self.lines.append(l)

    def ended(self):
        return not self.reader.is_alive()

    def stop(self):
        self.p.terminate()
        self.p.wait()


def wrote_at(lines, key, node_id):
    """Time of the first write of the entry of this node in the output of MONITOR. Redis stamps every command, so it
    does not matter when we read it."""
    for l in list(lines):
        at, _, rest = l.partition(" [")
        if rest.partition("] ")[2].lower().startswith(f'"hset" "{key}" "{node_id}" '.lower()):
            return float(at)
    return None


def cut(c):
    t0, before = time.time(), lease(c)
    name = f"{c.r.id}-k1"
    sh("docker", "network", "disconnect", c.t.net, name)
    # Nothing more reaches Redis from k1, so what is there now is what it holds.
    c.out["lease"] = max(before, lease(c))
    c.out["allow"] = LIMIT + max(c.out["lease"], FALLBACK)
    # Its entry runs out during the cut (5 s), so the first write of it after that comes from k1.
    time.sleep(max(0, 13 - (time.time() - t0)))
    m = Output(["docker", "exec", f"{c.r.id}-{c.node}", "timeout", "20", "redis-cli", "monitor"])
    try:
        while not m.lines:
            if time.time() - t0 > 20 or m.ended():
                raise RuntimeError(f"no MONITOR output from {c.node}")
            time.sleep(0.05)
        if m.lines[0].strip() != "OK":  # after the OK Redis shows every write
            raise RuntimeError(f"MONITOR on {c.node}: {m.lines[0][:200]}")
        time.sleep(max(0, 15 - (time.time() - t0)))
        sh("docker", "network", "connect", c.t.net, name)
        c.out["over"] = time.time()
        while True:
            ended = m.ended()  # asked before the look, so that the last lines are seen too
            c.out["wrote"] = wrote_at(m.lines, c.key, c.ids["k1"])
            if c.out["wrote"] or time.time() - c.out["over"] > 5 or ended:
                break
            time.sleep(0.1)
    finally:
        m.stop()


def denied(t):
    out = set()
    for n in t.names:
        rows = t.cli(n, "acl", "log", check=False).splitlines()
        obj = None
        for i, l in enumerate(rows[:-1]):
            if l == "object":
                obj = rows[i + 1]
            elif l == "username" and rows[i + 1] == "guard":
                out.add(obj)
    return sorted(out)


def tls_sync(c):
    """The pool hash must keep getting written through TLS and the limited user."""
    def last():
        try:
            return int(c.t.hash(*c.holder).get("last", 0)) if c.holder else 0
        except RuntimeError:
            return 0
    before = last()
    time.sleep(8)
    c.out["synced"] = last() > before
    if not c.out["synced"]:
        c.out["denied"] = denied(c.t)


def spread(x, status):
    """p99 of the time a request spent beyond its service time: MS for a 200, nothing for a 429."""
    d = sorted(b - a - (MS / 1000 if s == 200 else 0) for a, b, s in x.client.values() if s == status)
    if not d:
        raise AssertionError(f"no {status} at all")
    return d[int(len(d) * 0.99)]


def peak_in(x, a, b):
    return score.peak([(max(s, a), min(e, b)) for s, e in x.kong.values() if None not in (s, e) and e > a and s < b])


def jobs(seed, seconds):
    return sorted(j for i, k in enumerate(KONGS) for j in poisson(RATE / len(KONGS), seconds, MS, k, seed * 10 + i))


def once(name, seed):
    allow, build, hit, recover = CASES[name]
    seconds = LONGER.get(name, SECONDS)
    with Net() as r:
        t = build(r)
        ids = boot(r, t)
        time.sleep(4)
        plan = jobs(seed, seconds)
        base = r.load(plan, procs=2)
        eq(base.problems(LIMIT), [], "problems on the healthy run")
        time.sleep(3)
        c = SimpleNamespace(r=r, t=t, ids=ids, out={}, err=None, start=0, holder=None, node=None, key=None)
        try:
            c.holder = t.holder()
        except RuntimeError:
            if not t.tls:
                raise
        c.node, c.key = c.holder or (None, None)

        def during(start):
            c.start = start
            try:
                time.sleep(max(0, start + AT - time.time()))
                hit(c)
            except Exception:
                c.err = traceback.format_exc()
        x = r.load(plan, procs=2, during=during)
        if c.err:
            raise RuntimeError("the incident itself failed:\n" + c.err)

        allow, bad = c.out.get("allow", allow), []
        p = x.problems(allow)
        if p:
            bad.append(f"{len(p)} problems, first: {p[:3]}")
        before = peak_in(x, c.start, c.start + AT)  # the extra slots of `allow` are for the incident only
        if before > LIMIT:
            bad.append(f"peak before the incident is {before} > {LIMIT}")
        if "over" in c.out:  # the cut node is back: its extra must go
            # client and kong log share the ids r<run>-<n>, n is the place in the plan
            own, others = [], []
            for i, s in x.kong.items():
                if None not in s:
                    (own if plan[int(i.rsplit("-", 1)[1])][2] == "k1" else others).append(s)
            split = score.split_problem(own, others, LIMIT, max(c.out["lease"], FALLBACK))
            if split:
                bad.append(split)
            if c.out["wrote"] is None:
                bad.append("the cut node did not write within 5 s after it was connected again")
            strict = score.strict_from(c.out["over"], c.out["wrote"], SETTLE, DRAIN)
            late = peak_in(x, strict, c.start + seconds)
            c.out["last_over"] = score.last_over([s for s in x.kong.values() if None not in s], LIMIT, c.out["over"])
            if late > LIMIT:
                bad.append(f"peak from {strict - c.out['over']:.2f} s after the incident is {late} > {LIMIT}")
        top, now, was = peak_in(x, c.start + seconds - 5, c.start + seconds), spread(x, 200), spread(base, 200)
        for status, a, b in ((200, now, was), (429, spread(x, 429), spread(base, 429))):
            if a > b + 0.005:
                bad.append(f"p99 extra latency of a {status} {a * 1000:.1f} ms > healthy {b * 1000:.1f} ms + 5")
        if recover and top != LIMIT:
            bad.append(f"peak in the last 5 s is {top}, want {LIMIT}")
        if name in ("cluster_failover", "sentinel_failover") and c.out["failover"] is None:
            bad.append("no write of `last` on the new primary within 20 s")
        if name in ("tls_acl", "sentinel_tls_acl") and not c.out["synced"]:
            bad.append(f"`last` did not grow; ACL denied for guard: {c.out.get('denied') or 'nothing logged'}")
        note = (f"peak {x.peak()}/{allow}, 429 {x.count().get(429, 0) / len(x.client):.0%}, last-5s peak {top}, "
                f"p99 extra {now * 1000:.1f} ms (healthy {was * 1000:.1f})")
        if "failover" in c.out and c.out["failover"] is not None:
            note += f", first write {c.out['failover']:.1f} s after the kill"
        if "lease" in c.out:
            note += f", k1 lease {c.out['lease']}"
        if c.out.get("wrote"):
            note += f", k1 wrote {c.out['wrote'] - c.out['over']:.2f} s after it was back, limit strict from {strict - c.out['over']:.2f} s"
            if c.out["last_over"]:
                note += f", last over the limit {c.out['last_over'] - c.out['wrote']:.2f} s after that write"
        if bad:
            raise AssertionError("; ".join(bad) + " | " + note)
        return note


std = standalone
CASES = {
    "pause_1s": (50, std, pause(1000), True),
    "pause_3s": (50, std, pause(3000), True),
    "pause_5s": (50, std, pause(5000), True),
    "pause_10s": (50, std, pause(10000), True),
    "flush": (50, std, flush, True),
    "script_flush": (50, std, script_flush, True),
    "cluster_kill": (50, cluster, kill, False),
    "cluster_failover": (50, lambda r: cluster(r, replicas=1, node_timeout=2000), failover, True),
    "sentinel_failover": (50, sentinel, sentinel_failover, True),
    "cut": (50, cut_topo, cut, True),
    "tls_acl": (50, lambda r: cluster(r, tls=True), tls_sync, False),
    "sentinel_tls_acl": (50, lambda r: sentinel(r, tls=True), tls_sync, False),
}


def case(name, seeds):
    def run():
        notes, bad = [], []
        for seed in range(1, seeds + 1):
            try:
                notes.append(f"seed {seed}: {once(name, seed)}")
            except AssertionError as e:
                bad.append(f"seed {seed}: {e}")
        if bad:
            raise AssertionError("\n".join(bad))
        return "; ".join(notes)
    return run


if __name__ == "__main__":
    seeds = 1
    for i, a in enumerate(sys.argv):
        if a.startswith("--seeds"):
            seeds = int(a.split("=")[1] if "=" in a else sys.argv[i + 1])
            del sys.argv[i:i + (1 if "=" in a else 2)]
            break
    # One at a time: starting the containers of another case shows up in p99.
    main({n: case(n, seeds) for n in CASES}, together=1)
