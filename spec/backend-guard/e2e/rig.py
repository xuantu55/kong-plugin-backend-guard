"""Docker rig: Kong nodes, fake backend, Redis, open-loop load. Only images KONG_IMAGE (kong:3.9.1) and redis:7.2.
Time spans come from pre-function/post-function, never from the plugin under test."""
import json, os, pathlib, random, shutil, subprocess, sys, time, traceback, urllib.request, uuid
from concurrent.futures import ThreadPoolExecutor
sys.path.insert(0, str(pathlib.Path(__file__).parent))
import score

ROOT = pathlib.Path(__file__).resolve().parents[3]
KONG = os.environ.get("KONG_IMAGE", "kong:3.9.1")
# Runs after the guard gave the slot, so the span starts late, never early.
START = """local f = io.open("/logs/kong.log", "a") f:setvbuf("line")
return function() local id = kong.request.get_header("x-id") if not id then return end
kong.ctx.shared.rig = id ngx.update_time()
f:write(string.format("S %s %d %.3f\\n", id, ngx.worker.pid(), ngx.now())) end"""
# Runs before the guard returns the slot, so the span ends early, never late.
END = """local f = io.open("/logs/kong.log", "a") f:setvbuf("line")
return function() if not kong.ctx.shared.rig then return end ngx.update_time()
f:write(string.format("E %s %d %.3f\\n", kong.ctx.shared.rig, ngx.worker.pid(), ngx.now())) end"""


def sh(*a, check=True, **k):
    r = subprocess.run(a, capture_output=True, text=True, **k)
    if check and r.returncode:
        raise RuntimeError(f"{a}: {r.stdout}{r.stderr}")
    return r.stdout.strip()


class Rig:
    def __init__(self):
        self.id = "bgr" + uuid.uuid4().hex[:8]
        self.dir = pathlib.Path.home() / ".cache/backend-guard-rig" / self.id
        self.kongs = {}
        self.redis_ip = None
        self.runs = 0

    def __enter__(self):
        self.dir.mkdir(parents=True)
        sh("docker", "network", "create", self.id)
        self.log_dir("backend")
        self.run("backend", KONG, "nginx", "-p", "/tmp", "-c", "/w/spec/backend-guard/e2e/backend.conf", "-g", "daemon off;")
        self.backend_ip = self.address("backend")
        return self

    def address(self, name):
        """For the config of Kong. It asks DNS for SRV first, with each search domain of this machine: that takes 0.2 s
        at best and was seen to take 7 s, in which a new node has no Redis and goes on with fallback_limit."""
        return sh("docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", f"{self.id}-{name}")

    def __exit__(self, kind, *_):
        ids = sh("docker", "ps", "-aq", "--filter", f"label=rig={self.id}").split()
        if ids:
            sh("docker", "rm", "-f", *ids, check=False)
        sh("docker", "network", "rm", self.id, check=False)
        if kind is None:
            shutil.rmtree(self.dir)
        else:
            print("logs kept in", self.dir, file=sys.stderr)

    def log_dir(self, name):
        d = self.dir / name
        d.mkdir(exist_ok=True)
        d.chmod(0o777)
        return d

    def run(self, name, image, *cmd, env={}, ports=(), opts=()):
        a = ["docker", "run", "-d", "--label", f"rig={self.id}", "--network", self.id, "--name", f"{self.id}-{name}",
             "--network-alias", name, "--ulimit", "nofile=65535:65535", "-v", f"{ROOT}:/w:ro", "-v", f"{self.dir}:/rig"]
        if (self.dir / name).is_dir():
            a += ["-v", f"{self.dir / name}:/logs"]
        for k, v in env.items():
            a += ["-e", f"{k}={v}"]
        for p in ports:
            a += ["-p", f"127.0.0.1::{p}"]
        sh(*a, *opts, image, *cmd)

    def exec(self, name, *cmd, check=True):
        return sh("docker", "exec", f"{self.id}-{name}", *cmd, check=check)

    def port(self, name, p):
        return int(sh("docker", "port", f"{self.id}-{name}", str(p)).splitlines()[0].rsplit(":", 1)[1])

    def redis(self, name="redis", *extra):
        self.run(name, "redis:7.2", "redis-server", "--save", "", *extra)
        for _ in range(100):
            if self.exec(name, "redis-cli", "ping", check=False):
                self.redis_ip = self.address(name)
                return
            time.sleep(0.1)
        raise RuntimeError("redis did not start")

    def config(self, guard, service={}, plugins=()):
        p = [{"name": "pre-function", "config": {"log": [END]}}, {"name": "post-function", "config": {"access": [START]}}, *plugins]
        if guard is not None:
            if self.redis_ip and guard.get("redis", {}).get("host") == "redis":
                guard = {**guard, "redis": {**guard["redis"], "host": self.redis_ip}}
            p.append({"name": "backend-guard", "config": guard})
        return {"_format_version": "3.0", "services": [{"name": "s", "url": f"http://{self.backend_ip}:9000", "retries": 0,
                "routes": [{"name": "r", "paths": ["/"]}], "plugins": p, **service}]}

    def kong(self, name, config, workers=2, shm="kong_backend_guard 10m", env={}, wait=True):
        d = self.log_dir(name)
        (d / "kong.json").write_text(json.dumps(config))
        e = {"KONG_DATABASE": "off", "KONG_DECLARATIVE_CONFIG": "/logs/kong.json", "KONG_UNTRUSTED_LUA": "on",
             "KONG_PLUGINS": "bundled,backend-guard" if (ROOT / "kong/plugins/backend-guard/handler.lua").exists() else "bundled",
             "KONG_LUA_PACKAGE_PATH": "/w/?.lua;/w/spec/backend-guard/vendor/?.lua;;",
             "KONG_NGINX_WORKER_PROCESSES": workers, "KONG_ADMIN_LISTEN": "0.0.0.0:8001", "KONG_PROXY_ACCESS_LOG": "off",
             "KONG_PROXY_ERROR_LOG": "/dev/stderr", "KONG_LOG_LEVEL": "warn"}
        if shm:
            e["KONG_NGINX_HTTP_LUA_SHARED_DICT"] = shm
        self.run(name, KONG, env={**e, **env}, ports=(8000, 8001))
        self.kongs[name] = d
        if wait:
            self.wait_kong(name)

    def wait_kong(self, name):
        for _ in range(150):
            if sh("docker", "inspect", "-f", "{{.State.Running}}", f"{self.id}-{name}") != "true":
                break
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{self.port(name, 8001)}/status", timeout=1).read()
                return
            except OSError:
                time.sleep(0.1)
        raise RuntimeError(f"{name} did not start:\n" + self.logs(name)[-3000:])

    def logs(self, name):
        r = subprocess.run(["docker", "logs", f"{self.id}-{name}"], capture_output=True, text=True)
        return r.stdout + r.stderr

    def metrics(self, name):
        """backend_guard samples as {'inflight{pool="x"}': value}."""
        text = urllib.request.urlopen(f"http://127.0.0.1:{self.port(name, 8001)}/metrics", timeout=5).read().decode()
        out = {}
        for l in text.splitlines():
            if l.startswith("kong_backend_guard_"):
                k, v = l[len("kong_backend_guard_"):].rsplit(" ", 1)
                out[k] = float(v)
        return out

    def load(self, jobs, procs=1, lead=1.0, during=None):
        """jobs: (at seconds, service ms, kong name[, give up ms]). Returns ids in order and the logs of this run."""
        self.runs += 1
        tag, start = f"r{self.runs}-", time.time() + lead + 0.3 * procs
        d = self.dir / f"gen{self.runs}"
        d.mkdir()
        d.chmod(0o777)
        lines = [[] for _ in range(procs)]
        for i, (at, ms, kong, *quit) in enumerate(jobs):
            lines[i % procs].append(f"{tag}{i} {at * 1000:.3f} {ms} {kong}" + (f" {quit[0]}" if quit else ""))
        ps = []
        for n, l in enumerate(lines):
            (d / f"in{n}").write_text("\n".join(l) + "\n")
            ps.append(subprocess.Popen(["docker", "run", "--rm", "--label", f"rig={self.id}", "--network", self.id,
                "--ulimit", "nofile=65535:65535", "-v", f"{ROOT}:/w:ro", "-v", f"{self.dir}:/rig", KONG, "resty", "-c", "30000",
                "/w/spec/backend-guard/e2e/gen.lua", f"/rig/{d.name}/in{n}", f"/rig/{d.name}/out{n}", str(start)],
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True))
        if during:
            during(start)
        for p in ps:
            text = p.communicate()[0]
            if p.returncode:
                raise RuntimeError("load generator failed: " + text[-2000:])
        time.sleep(0.5)
        return self.collect(tag, d, len(jobs))

    def collect(self, tag, d, want):
        client, lag = {}, []
        for f in d.glob("out*"):
            for l in f.read_text().splitlines():
                i, plan, sent, done, status = l.split()
                client[i] = (float(sent), float(done), int(status) if status.isdigit() else status)
                lag.append(float(sent) - float(plan))
        if len(client) != want:
            raise RuntimeError(f"client log has {len(client)} of {want} requests")
        lag.sort()
        p99 = lag[int(len(lag) * 0.99)] if lag else 0
        if p99 > 0.020:
            raise RuntimeError(f"load generator is late: p99 {p99 * 1000:.0f} ms, this run proves nothing")
        kong, pids, backend = {}, {}, {}
        for d in self.kongs.values():
            f = d / "kong.log"
            for l in f.read_text().splitlines() if f.exists() else ():
                what, i, pid, t = l.split()
                if i.startswith(tag):
                    a, b = kong.get(i, (None, None))
                    kong[i] = (float(t), b) if what == "S" else (a, float(t))
                    pids[i] = int(pid)
        f = self.dir / "backend/backend.log"  # not there while every request so far was rejected
        for l in f.read_text().splitlines() if f.exists() else ():
            i, a, b = l.split()
            if i.startswith(tag):
                backend[i] = (float(a), float(b))
        return Result(client, kong, backend, pids)


class Result:
    def __init__(self, client, kong, backend, pids):
        self.client, self.kong, self.backend, self.pids = client, kong, backend, pids

    def count(self):
        c = {}
        for _, _, s in self.client.values():
            c[s] = c.get(s, 0) + 1
        return c

    def peak(self):
        return score.peak([s for s in self.kong.values() if None not in s])

    def problems(self, limit, explained={}):
        return score.check(self.client, self.kong, self.backend, limit, explained)


def eq(got, want, what):
    if got != want:
        raise AssertionError(f"{what}: got {got}, want {want}")


def poisson(rate, seconds, ms, kong, seed=1, at=0):
    """Open-loop arrivals at `rate` per second, each `ms` long."""
    rnd, t, jobs = random.Random(seed), at, []
    while True:
        t += rnd.expovariate(rate)
        if t >= at + seconds:
            return jobs
        jobs.append((t, ms, kong))


def main(cases, together=4):
    """Runs the cases named on the command line, or all of them, `together` at a time."""
    def one(name):
        t = time.time()
        try:
            return name, None, cases[name](), time.time() - t
        except Exception:
            return name, traceback.format_exc(), None, time.time() - t
    with ThreadPoolExecutor(together) as pool:
        results = list(pool.map(one, sys.argv[1:] or cases))
    for name, err, note, took in results:
        print("FAIL" if err else "ok  ", f"{name} ({took:.0f}s)", note or "", "\n" + err if err else "")
    sys.exit(any(r[1] for r in results))
