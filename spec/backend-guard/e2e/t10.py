"""T10: Kong nodes join and leave, restart one by one, and enforce is switched on, all under load.
usage: t10.py [--seeds N] [case ...]"""
import bisect, json, math, statistics, sys, time, traceback, urllib.request
from concurrent.futures import ThreadPoolExecutor
from rig import Rig, eq, main, poisson, sh
import score

LIMIT, MS, KONGS, MAX_RATE = 200, 200, 12, 700
LOW, HIGH = round(0.7 * LIMIT / (MS / 1000)), round(1.3 * LIMIT / (MS / 1000))
GUARD = {"limit": LIMIT, "limit_scope": "cluster", "group": "g", "hold_timeout": 1, "fallback_limit": 2,
         "redis": {"mode": "standalone", "host": "redis"}}
BEFORE, AFTER, SLACK, LEAD = 5, 10, 0.05, 1  # LEAD: a Kong stops taking requests this long before it is stopped
# The real times are only known at run time, so the marks are wide and checked afterwards.
ADD, JOIN, LEAVE, END = 10, 25, 40, 55  # scale: launch 8 Kong at ADD, they take requests from JOIN until LEAVE
WARM, SLOT = 15, 14  # rolling: Kong i is out of rotation for SLOT s from WARM + i * SLOT
FLIP, POST_BY, FLIP_END = 10, 15, 30  # enforce: the POSTs start at FLIP and must all be done by POST_BY


def sleep_to(t):
    time.sleep(max(0, t - time.time()))


def schedule(segments, rate, seed):
    """segments: (from s, to s, hosts). The total rate is shared evenly by the hosts of a segment."""
    return sorted(j for n, (a, b, hosts) in enumerate(segments) for i, h in enumerate(hosts)
                  for j in poisson(rate / len(hosts), b - a, MS, h, seed * 10000 + n * 100 + i, a))


def boot(r, names, guard):
    r.redis()
    cfg = r.config(guard)
    for k in names:
        r.kong(k, cfg, wait=False)
    for k in names:
        r.wait_kong(k)
    return cfg


def bring(r, name, cfg):
    r.kong(name, cfg)
    return time.time()


def drive(r, plan, rate, during, fail):
    x = r.load(plan, procs=math.ceil(rate / MAX_RATE), during=during)
    if fail:
        raise AssertionError("the changes did not run as planned:\n" + "\n".join(fail))
    return x, [f"r{r.runs}-{i}" for i in range(len(plan))]


class Rejects:
    """Share of 429 among the requests planned in a time range (seconds after the start of the load)."""
    def __init__(self, plan, x, ids):
        self.at, self.cum = [t for t, *_ in plan], [0]
        for i in ids:
            self.cum.append(self.cum[-1] + (x.client[i][2] == 429))

    def ratio(self, lo, hi):
        a, b = bisect.bisect_left(self.at, lo), bisect.bisect_left(self.at, hi)
        return (self.cum[b] - self.cum[a]) / (b - a) if b > a else 0.0


def exact(x, plan, ids, lo, hi):
    """score.exact_reject_ratio of the same arrivals in [lo, hi); a rejected request gets the median service time."""
    spans = [x.kong.get(i, (None, None)) for i in ids]
    seen = [b - a for a, b in spans if None not in (a, b)]
    med = statistics.median(seen) if seen else MS / 1000
    rows = [(t, b - a if None not in (a, b) else med) for (t, *_), (a, b) in zip(plan, spans) if lo <= t < hi]
    return score.exact_reject_ratio([t for t, _ in rows], [s for _, s in rows], LIMIT, GUARD["hold_timeout"])


def judge(x, plan, ids, events, base=None):
    """events: {second: what}. In the AFTER s after a change the rejects must stay within SLACK of
    base(second), by default the rate of the BEFORE s ahead of it. Returns (problems, note)."""
    q, bad, worst, rec = Rejects(plan, x, ids), [], (-1.0, ""), 0
    for t, what in sorted(events.items()):
        ref = base(t) if base else q.ratio(t - BEFORE, t)
        got = q.ratio(t, t + AFTER)
        if got > ref + SLACK:
            bad.append(f"{what} at {t:.0f}s: rejected {got:.3f} in the next {AFTER} s, allowed {ref:.3f} + {SLACK}")
        worst = max(worst, (got - ref, f"{what} at {t:.0f}s: {got:.3f} vs {ref:.3f}"))
        rec = max([rec] + [k + 1 for k in range(AFTER) if q.ratio(t + k, t + k + 1) > ref + SLACK])
    return bad, (f"429 {x.count().get(429, 0) / len(x.client):.1%}, worst change [{worst[1]}], "
                 f"over the allowed rate until {rec} s after a change")


def basic(x, limit_at):
    eq({s: n for s, n in x.count().items() if str(s).startswith("5")}, {}, "5xx")
    p = x.problems(limit_at)
    return [f"{len(p)} problems, first: {p[:3]}"] if p else []


def finish(bad, note):
    if bad:
        raise AssertionError("; ".join(bad) + " | " + note)
    return note


def scale_case(r, seed):
    names = [f"k{i}" for i in range(1, KONGS + 1)]
    few, more = names[:4], names[4:]
    cfg = boot(r, few, GUARD)
    plan = schedule([(0, JOIN, few), (JOIN, LEAVE, names), (LEAVE, END, few)], LOW, seed)
    fail = []

    def during(start):
        try:
            sleep_to(start + ADD)
            with ThreadPoolExecutor(len(more)) as pool:
                ready = max(pool.map(lambda k: bring(r, k, cfg), more)) - start
            if ready > JOIN:
                fail.append(f"the new Kong were ready at {ready:.1f}s, traffic to them starts at {JOIN}s")
            sleep_to(start + LEAVE + LEAD)
            with ThreadPoolExecutor(len(more)) as pool:
                list(pool.map(lambda k: sh("docker", "stop", f"{r.id}-{k}"), more))
        except Exception:
            fail.append(traceback.format_exc())

    x, ids = drive(r, plan, LOW, during, fail)
    bad, note = judge(x, plan, ids, {JOIN: "8 Kong join", LEAVE: "8 Kong leave"})
    return finish(basic(x, LIMIT) + bad, f"peak {x.peak()}/{LIMIT}, {note}")


def rolling_case(r, seed):
    names = [f"k{i}" for i in range(1, KONGS + 1)]
    cfg = boot(r, names, GUARD)

    def out(i):
        return WARM + i * SLOT

    # A restarted Kong has a new address; it comes back as k<i>b so the generator never uses a stale DNS answer.
    def hosts(lo, hi):
        return [k if hi <= out(i) else k + "b" for i, k in enumerate(names) if hi <= out(i) or lo >= out(i) + SLOT]

    end = out(KONGS) + AFTER
    cuts = sorted({0, end} | {out(i) for i in range(KONGS + 1)})
    plan = schedule([(lo, hi, hosts(lo, hi)) for lo, hi in zip(cuts, cuts[1:])], LOW, seed)
    events, fail = {}, []
    for i, k in enumerate(names):
        for t, what in ((out(i), f"{k} out"), (out(i) + SLOT, f"{k} back")):
            events[t] = f"{events[t]}, {what}" if t in events else what

    def during(start):
        try:
            for i, k in enumerate(names):
                sleep_to(start + out(i) + LEAD)
                sh("docker", "stop", f"{r.id}-{k}")
                ready = bring(r, k + "b", cfg) - start
                if ready > out(i) + SLOT:
                    fail.append(f"{k}b was ready at {ready:.1f}s, traffic to it starts at {out(i) + SLOT}s")
                    return
        except Exception:
            fail.append(traceback.format_exc())

    x, ids = drive(r, plan, LOW, during, fail)
    bad, note = judge(x, plan, ids, events)
    return finish(basic(x, LIMIT) + bad, f"peak {x.peak()}/{LIMIT}, {note}")


def enforce_case(r, seed):
    names = [f"k{i}" for i in range(1, KONGS + 1)]
    boot(r, names, {**GUARD, "enforce": False})
    body = json.dumps(r.config({**GUARD, "enforce": True})).encode()
    ports = {k: r.port(k, 8001) for k in names}
    plan = schedule([(0, FLIP_END, names)], HIGH, seed)
    done, fail = {}, []

    def post(k):
        urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{ports[k]}/config", body,
                                                      {"Content-Type": "application/json"}), timeout=10).read()
        return time.time()

    def during(start):
        try:
            sleep_to(start + FLIP)
            with ThreadPoolExecutor(KONGS) as pool:
                done["last"] = max(pool.map(post, names))
            done["start"] = start
            if done["last"] - start > POST_BY:
                fail.append(f"the last POST was done at {done['last'] - start:.1f}s, the mark is {POST_BY}s")
        except Exception:
            fail.append(traceback.format_exc())

    x, ids = drive(r, plan, HIGH, during, fail)
    at = done["last"] - done["start"]
    spans = [s for s in x.kong.values() if None not in s]
    longest = max(b - a for a, b in spans)
    t0 = done["last"] + longest
    after = score.peak([(max(a, t0), b) for a, b in spans if b > t0])
    bad, note = judge(x, plan, ids, {at: "enforce on"}, base=lambda t: exact(x, plan, ids, t, t + AFTER))
    bad = basic(x, len(x.client)) + bad
    if x.peak() <= LIMIT:
        bad.append(f"peak {x.peak()} never went over {LIMIT} in dry-run, the case proves nothing")
    if after > LIMIT:
        bad.append(f"peak {after} > {LIMIT} from the last POST + {longest * 1000:.0f} ms")
    return finish(bad, f"peak {x.peak()} in dry-run, {after}/{LIMIT} after enforce, longest span {longest * 1000:.0f} ms, "
                       f"last POST at {at:.1f}s, {note}")


CASES = {"scale": scale_case, "rolling": rolling_case, "enforce": enforce_case}


def case(name, seeds):
    def run():
        notes, bad = [], []
        for seed in range(1, seeds + 1):
            try:
                with Rig() as r:
                    notes.append(f"seed {seed}: {CASES[name](r, seed)}")
            except AssertionError as e:
                bad.append(f"seed {seed}: {e}")
            except Exception:  # e.g. "load generator is late": a failed run, not a pass
                bad.append(f"seed {seed}: {traceback.format_exc()}")
        if bad:
            raise AssertionError("\n".join(bad))
        return "; ".join(notes)
    return run


if __name__ == "__main__":
    seeds = 3
    for i, a in enumerate(sys.argv):
        if a.startswith("--seeds"):
            seeds = int(a.split("=")[1] if "=" in a else sys.argv[i + 1])
            del sys.argv[i:i + (1 if "=" in a else 2)]
            break
    # About 700-1300 requests/s per case: one case at a time, or the generator would run late.
    main({n: case(n, seeds) for n in CASES}, together=1)
