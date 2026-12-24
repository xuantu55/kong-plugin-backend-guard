"""Split network: two Redis primaries take writes at the same time. usage: split.py [--seeds N] [case ...]

Side A: the old primary, Kong k1 and k2, and in Sentinel mode one of the three sentinels.
Side B: the other Redis servers and sentinels, Kong k3 and k4. All Kong nodes keep the client and the backend.
A packet between Redis or Sentinel on one side and anything on the other side is dropped without an answer.
Every side alone gets more load than the whole limit, so each of them wants all slots."""
import json, os, pathlib, re, sys, time, traceback
import score
from rig import KONG, main, sh
from t8 import KONGS, LIMIT, MS, Net, Output, boot, cluster, ip, poisson, sentinel

RATE, AT, AFTER = 600, 6, 25  # requests per second of all nodes together; second of the split; seconds after it is over
TOOLS = os.environ.get("SPLIT_IMAGE", "kindest/node:v1.37.0")  # any image with nsenter and iptables; used only to change the network
SIDE_A = ("k1", "k2")


def rules(r, a, b, on):
    """Drops, or no longer drops, what the containers of a and b send each other. One container does it all, so the
    change takes well under a second."""
    pid = {n: sh("docker", "inspect", "-f", "{{.State.Pid}}", f"{r.id}-{n}") for n in a + b}
    lines = []
    for mine, other in ((a, b), (b, a)):
        for n in mine:
            far = ",".join(ip(r, o) for o in other if not (n in KONGS and o in KONGS))
            lines.append(f"nsenter -t {pid[n]} -n iptables -w {'-A' if on else '-D'} INPUT -s {far} -j DROP & p=\"$p $!\"")
    lines.append("for q in $p; do wait $q; done")
    r.exec("net", "sh", "-ec", "\n".join(lines))
    return time.time()


class Watch:
    """Role and content of the pool hash on every Redis server, about twice per second."""
    LOOP = 'while :; do echo "T $(date +%s.%N) $(redis-cli role | head -n1)"; redis-cli hgetall "$0" | paste -sd " " -; sleep 0.4; done'

    def __init__(self, r, t, key):
        self.out = {n: Output(["docker", "exec", f"{r.id}-{n}", "sh", "-c", self.LOOP, key]) for n in t.names}

    def rows(self):
        """(time, server, role, time of the last write, {Kong node: (slots, number of its last report)}), sorted by time."""
        res = []
        for name, o in self.out.items():
            o.stop()
            lines = [l.split() for l in list(o.lines)]
            for head, body in zip(lines, lines[1:]):
                if head[:1] != ["T"] or body[:1] == ["T"]:
                    continue
                h = dict(zip(body[::2], body[1::2])) if len(body) % 2 == 0 else {}
                held = {f: (int(v.split("|")[0]), int(v.split("|")[3])) for f, v in h.items() if "|" in v}
                last = int(h["last"]) / 1000 if h.get("last", "").isdigit() else 0
                res.append((float(head[1]), name, head[2] if len(head) > 2 else "", last, held))
        return sorted(res, key=lambda x: x[:2])


def writes(rows, a, b):
    """{server: [(from, to)]} between a and b: a server that was `master` in two samples in a row, with a newer write of
    the pool in the second. A replica only copies writes, so what it got from its primary does not count."""
    seen, out = {}, {}
    for at, name, role, last, _ in rows:
        prev, seen[name] = seen.get(name), (role, last)
        if prev and prev[0] == role == "master" and a < prev[1] < last < b and last - prev[1] < 1.5:
            out.setdefault(name, []).append((prev[1], last))
    return out


def both_write(w):
    """Times at which two servers took writes: one wrote between two writes of the other, and the other way round."""
    return sorted(max(p[0], q[0]) for m in w for n in w if m < n for p in w[m] for q in w[n] if max(p[0], q[0]) < min(p[1], q[1]))


def slots(held):
    return sum(n for n, _ in held.values())


def reports(rows, server, a, b):
    """Kong nodes from which this primary got a new report between a and b. An entry alone proves nothing: it can be old."""
    first, new = {}, set()
    for at, name, role, _, held in rows:
        if name == server and role == "master" and a < at < b:
            new |= {n for n, (_, seq) in held.items() if seq > first.setdefault(n, seq)}
    return new


def changes(t, names):
    """Changes to the data that each server ever made or copied. The servers never save, so Redis never resets this
    counter: two equal readings prove that there was no write in between, also none that the samples missed."""
    return {n: int(re.search(r"rdb_changes_since_last_save:(\d+)", t.cli(n, "info", "persistence"))[1]) for n in names}


def refused(before, after, answers):
    """What speaks against `the new primary takes no writes during the split`."""
    bad = [f"{n} took {after[n] - before[n]} writes during the split" for n in before if after[n] != before[n]]
    if not answers or any("NOREPLICAS" not in v for v in answers.values()):
        bad.append(f"a write to the new primary was not refused for lack of replicas: {answers}")
    return bad


def proof(rows, expect, old, cut, heal, end):
    """What the run did not show, so that a run in which nothing happened does not pass. `cut`: the split is complete."""
    bad, w, late = [], writes(rows, cut, heal), writes(rows, end - 5, end)
    if not any(role == "master" and name != old and cut < at < heal for at, name, role, _, _ in rows):
        bad.append("no other server became primary during the split")
    if expect == "both" and not both_write(w):
        bad.append("no moment with two primaries that both take writes")
    if expect != "refused" and not set(w) - {old}:
        bad.append("the new primary took no writes during the split")
    if len(late) != 1 or any(len(reports(rows, n, end - 5, end)) != len(KONGS) for n in late) or any(
            slots(held) > LIMIT for at, name, _, _, held in rows if name in late and at > end - 5):
        bad.append(f"in the last 5 s not all nodes share one primary: writes on {sorted(late)}")
    return bad


def spans(x, plan, names, only=True):
    return [s for i, s in x.kong.items() if None not in s and (plan[int(i.rsplit("-", 1)[1])][2] in names) == only]


def peak_in(ss, a, b):
    return score.peak([(max(s, a), min(e, b)) for s, e in ss if e > a and s < b])


def once(name, seed):
    build, hold, expect, allow = CASES[name]
    seconds = AT + hold + AFTER
    with Net() as r:
        t = build(r)
        boot(r, t)
        sh("docker", "run", "-d", "--privileged", "--pid=host", "--network=none", "--label", f"rig={r.id}", "--name", f"{r.id}-net",
           "--entrypoint", "sleep", TOOLS, "infinity")
        time.sleep(4)
        node, key = t.holder()
        if name == "cluster_overlap":  # only this server waits long before it notices that it is alone
            t.cli(node, "config", "set", "cluster-node-timeout", "60000")
        a = [node, *SIDE_A] + (["s1"] if t.conf["mode"] == "sentinel" else [])
        b = [n for n in [*t.names, *KONGS] + (["s2", "s3"] if t.conf["mode"] == "sentinel" else []) if n not in a]
        plan = sorted(j for i, k in enumerate(KONGS) for j in poisson(RATE / len(KONGS), seconds, MS, k, seed * 10 + i))
        w, c = Watch(r, t, key), {}

        def during(start):
            c["start"] = start
            try:
                time.sleep(max(0, start + AT - time.time()))
                c["cut"] = time.time()
                c["cut_took"] = rules(r, a, b, True) - c["cut"]
                others = [n for n in t.names if n != node]
                if expect == "refused":
                    c["before"] = changes(t, others)
                time.sleep(max(0, start + AT + hold - time.time()))
                if expect == "refused":
                    new = [n for n in others if t.cli(n, "role").startswith("master")]
                    c["answers"] = {n: t.cli(n, "set", "split:probe", "1", check=False) for n in new}
                    # From here to the end of the split no server of side B can write, so the reading below also
                    # covers the moment between it and the end of the split.
                    for n in others:
                        if t.cli(n, "client", "pause", "60000", "write") != "OK":
                            raise RuntimeError(f"{n} did not pause writes")
                    c["after"] = changes(t, others)
                c["heal0"] = time.time()
                c["heal"] = rules(r, a, b, False)
                if expect == "refused":
                    for n in others:
                        t.cli(n, "client", "unpause")
            except Exception:
                c["err"] = traceback.format_exc()
        x = r.load(plan, procs=4, during=during)
        rows = w.rows()
        if "err" in c:
            raise RuntimeError("the split itself failed:\n" + c["err"])

        bad, start, end = [], c["start"], c["start"] + seconds
        all_, sa = spans(x, plan, KONGS), spans(x, plan, SIDE_A)
        sb = spans(x, plan, SIDE_A, False)
        p = x.problems(allow)
        if p:
            bad.append(f"{len(p)} problems, first: {p[:3]}")
        for side, ss in (("A", sa), ("B", sb)):
            if peak_in(ss, start, c["heal0"]) > LIMIT:
                bad.append(f"side {side} alone has {peak_in(ss, start, c['heal0'])} > {LIMIT}")
        before = peak_in(all_, start, c["cut"])
        if before > LIMIT:
            bad.append(f"peak before the split is {before} > {LIMIT}")
        both = both_write(writes(rows, c["cut"], c["heal0"]))
        bad += proof(rows, expect, node, c["cut"] + c["cut_took"], c["heal0"], end)
        if expect == "refused":
            bad += refused(c["before"], c["after"], c["answers"])
        during_split = peak_in(all_, c["cut"], c["heal0"])
        if (during_split > LIMIT) != (expect != "refused"):
            bad.append(f"peak during the split is {during_split}, want {'at most' if expect == 'refused' else 'more than'} {LIMIT}")
        over = score.last_over(all_, LIMIT, c["cut"])
        back = over - c["heal"] if over else None
        last = peak_in(all_, end - 5, end)
        if last != LIMIT:
            bad.append(f"peak in the last 5 s is {last}, want {LIMIT}")
        first_over = next((s for s in range(0, int(end - c["cut"])) if peak_in(all_, c["cut"] + s, c["cut"] + s + 1) > LIMIT), None)
        steps = [f"{peak_in(all_, start + s, start + s + 1)}({peak_in(sa, start + s, start + s + 1)}+{peak_in(sb, start + s, start + s + 1)})"
                 for s in range(seconds)]
        errors = sum(len(re.findall(r"\[(?:error|crit|alert|emerg)\]", r.logs(k))) for k in KONGS)
        res = {"case": name, "seed": seed, "peak": peak_in(all_, start, end), "allow": allow, "peak_A": peak_in(sa, start, end), "peak_B": peak_in(sb, start, end),
               "before": before, "last5": last, "status": x.count(), "over_first_s_after_cut": first_over,
               "back_after_heal_s": round(back, 2) if back is not None else None,
               "two_primaries_from_cut_s": [round(both[0] - c["cut"], 1), round(both[-1] - c["cut"], 1)] if both else None,
               "cut_took_s": round(c["cut_took"], 2), "heal_took_s": round(c["heal"] - c["heal0"], 2), "heal_at_s": round(c["heal"] - c["cut"], 1),
               "refused": [c["before"], c["after"], c["answers"]] if expect == "refused" else None, "kong_error_lines": errors, "problems": bad, "per_second": steps,
               "redis": [(round(at - c["cut"], 1), n, role, round(at - l, 2), slots(h), len(h)) for at, n, role, l, h in rows if h and role]}
        out = os.environ.get("SPLIT_OUT")
        if out:
            pathlib.Path(out, f"{name}-{seed}-{int(time.time())}.json").write_text(json.dumps(res, indent=1))
            for k in KONGS:
                pathlib.Path(out, f"{name}-{seed}-{k}.log").write_text(r.logs(k))
        note = {k: v for k, v in res.items() if k not in ("per_second", "redis", "problems", "case")}
        if bad:
            raise AssertionError("; ".join(bad) + f" | {note}")
        return note


def guarded(r, more=False):
    """Sentinel, and a primary without a replica stops taking writes. With `more`, a second replica: then the new
    primary has one too."""
    t = sentinel(r)
    if more:
        t.start("h3", "--replicaof", ip(r, "h1"), "6379")
        t.names.append("h3")
        for n in ("s1", "s2", "s3"):
            for _ in range(300):
                rows = r.exec(n, "redis-cli", "-p", "26379", "sentinel", "master", "main").splitlines()
                if dict(zip(rows[::2], rows[1::2])).get("num-slaves") == "2":
                    break
                time.sleep(0.1)
            else:
                raise RuntimeError(f"sentinel {n} does not see the second replica")
    for n in t.names:
        t.cli(n, "config", "set", "min-replicas-max-lag", "2")
        t.cli(n, "config", "set", "min-replicas-to-write", "1")
    return t


# build, seconds of split, what must happen, most requests at once
#   both: two primaries take writes at the same time; new: the new primary takes writes; refused: it takes none
CASES = {
    "sentinel": (sentinel, 25, "both", 2 * LIMIT),
    "sentinel_min_replicas": (guarded, 25, "refused", 2 * LIMIT),
    "sentinel_min_replicas_2": (lambda r: guarded(r, True), 25, "new", 2 * LIMIT),
    # The old primary stops at about the time the new one is elected, so both at once is not certain here.
    "cluster": (lambda r: cluster(r, replicas=1, node_timeout=15000), 40, "new", 2 * LIMIT),
    "cluster_overlap": (lambda r: cluster(r, replicas=1, node_timeout=5000), 25, "both", 2 * LIMIT),
    "cluster_2s": (lambda r: cluster(r, replicas=1, node_timeout=2000), 25, "new", 2 * LIMIT),
}


def case(name, seeds):
    def run():
        notes, bad = [], []
        for seed in range(1, seeds + 1):
            try:
                notes.append(f"seed {seed}: {once(name, seed)}")
            except (AssertionError, RuntimeError) as e:
                bad.append(f"seed {seed}: {e}")
            print(name, (notes + bad)[-1] if not bad else bad[-1], flush=True)
        if bad:
            raise AssertionError("\n".join(bad))
        return "; ".join(notes)
    return run


if __name__ == "__main__":
    seeds = 3
    if "--seeds" in sys.argv:
        i = sys.argv.index("--seeds")
        seeds = int(sys.argv[i + 1])
        del sys.argv[i:i + 2]
        if seeds < 1:
            sys.exit("--seeds must be at least 1")
    main({n: case(n, seeds) for n in CASES}, together=1)
