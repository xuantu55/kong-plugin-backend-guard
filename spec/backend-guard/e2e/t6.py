"""T6/T7: 12 Kong, one Redis, limit_scope=cluster, against one exact counter.
usage: t6.py [--limits 50,200] [--only <case>] [--seeds 3] [--seconds 40] [--load 0.7]
(limit < 50 is T7, and with another --load too: rejects are only printed)"""
import argparse, math, statistics, sys, time, traceback
import score
from rig import Rig, eq, poisson

KONGS, LOAD, WARM, T6_FROM, MAX_RATE = 12, 0.7, 5, 50, 2400
# A busy machine stretches a request of 20 ms, and the run is then no longer one at 70%: such a run is invalid.
# Not for longer requests: they are few, so their load varies by itself.
REAL_LOAD = {20: (0.68, 0.72)}
GUARD = {"limit_scope": "cluster", "group": "g", "hold_timeout": 1, "fallback_limit": 1,
         "redis": {"mode": "standalone", "host": "redis"}}
SPREADS = {"even": [1] * KONGS, "skew": [6] + [1] * (KONGS - 1)}  # skew: one Kong gets 6x each other Kong
CASES = {f"{'2s' if ms == 2000 else f'{ms}ms'}-{spread}": (ms, spread) for ms in (20, 200, 2000) for spread in SPREADS}


def jobs(rate, seconds, ms, spread, seed):
    w = SPREADS[spread]
    out = []
    for n, k in enumerate(w):
        out += poisson(rate * k / sum(w), seconds, ms, f"k{n + 1}", seed=seed * 100 + n)
    return sorted(out)


def one(r, limit, case, seed, seconds, load):
    ms, spread = CASES[case]
    rate = load * limit / (ms / 1000)
    plan = jobs(rate, seconds, ms, spread, seed)
    x = r.load(plan, procs=max(1, math.ceil(rate / MAX_RATE)))
    ids = [f"r{r.runs}-{i}" for i in range(len(plan))]
    eq(len(x.client), len(plan), "requests in the client log")
    # Served requests: the span seen in the Kong log. Rejected ones: the median of the run.
    spans = [x.kong.get(i, (None, None)) for i in ids]
    seen = [b - a for a, b in spans if None not in (a, b)]
    med = statistics.median(seen) if seen else ms / 1000
    service = [b - a if None not in (a, b) else med for a, b in spans]
    rej = [x.client[i][2] == 429 for i in ids]
    late = [q for (t, *_), q in zip(plan, rej) if t >= WARM]
    got, got_late = sum(rej) / len(rej), (sum(late) / len(late) if late else 0.0)
    # The gate covers the whole run, cold start included. The part after the warm-up is printed next to it.
    want = score.exact_reject_ratio([t for t, *_ in plan], service, limit, 1.0)
    tail = [(t, s) for (t, *_), s in zip(plan, service) if t >= WARM]
    want_late = score.exact_reject_ratio([t for t, _ in tail], [s for _, s in tail], limit, 1.0)
    problems, peak = x.problems(limit), x.peak()
    # The load that really ran: on a machine short of CPU the requests take longer than planned.
    real = sum(service) / seconds / limit
    why = []
    gate = limit >= T6_FROM and load == LOAD
    low, high = REAL_LOAD.get(ms, (0, math.inf)) if gate else (0, math.inf)
    invalid = not low <= real <= high
    if peak > limit:
        why.append(f"peak {peak} > {limit}")
    if problems:
        why.append(f"{len(problems)} problems, first: {problems[0]}")
    if invalid:
        why.append(f"INVALID, run it again: real load {real:.1%} is not {low:.0%}-{high:.0%}")
    elif gate and got > want + 0.01:
        why.append(f"rejected {got:.3f} > exact {want:.3f} + 0.01")
    return dict(limit=limit, case=case, seed=seed, got=got, late=got_late, want=want, want_late=want_late, real=real, peak=peak, invalid=invalid, why=why)


def table(rows):
    print(f"\n{'limit':>5} {'case':<10} {'seed':>4} {'rejected':>9} {'exact':>7} {'after 5s':>9} {'exact':>7} {'peak':>5} {'load':>5}  result")
    for q in rows:
        if "got" in q:
            print(f"{q['limit']:>5} {q['case']:<10} {q['seed']:>4} {q['got']:>9.3f} {q['want']:>7.3f} {q['late']:>9.3f} {q['want_late']:>7.3f} {q['peak']:>5} {q['real']:>5.0%}  "
                  + ("FAIL: " + "; ".join(q["why"]) if q["why"] else "ok"))
        else:
            print(f"{q['limit']:>5} {q['case']:<10} {q['seed']:>4} {'-':>9} {'-':>7} {'-':>9} {'-':>7} {'-':>5} {'-':>5}  FAIL: {q['why'][0]}")


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--limits", default="50,200")
    a.add_argument("--only")
    a.add_argument("--seeds", type=int, default=3)
    a.add_argument("--seconds", type=int, default=40)
    a.add_argument("--load", type=float, default=LOAD)
    a = a.parse_args()
    cases = [c for c in CASES if a.only in (None, c)]
    if not cases:
        sys.exit(f"no case {a.only}; cases: {', '.join(CASES)}")
    rows = []

    def add(q):
        rows.append(q)
        if "got" in q:
            print(f"{q['limit']} {q['case']} seed {q['seed']}: rejected {q['got']:.3f} exact {q['want']:.3f} (after 5s {q['late']:.3f}, exact {q['want_late']:.3f}), "
                  f"peak {q['peak']}/{q['limit']}, real load {q['real']:.1%} " + ("FAIL: " + "; ".join(q["why"]) if q["why"] else "ok"), flush=True)
        else:
            print(f"{q['limit']} {q['case']} seed {q['seed']}: FAIL: {q['why'][0]}", flush=True)

    for limit in (int(v) for v in a.limits.split(",")):
        try:
            with Rig() as r:
                r.redis()
                cfg = r.config({**GUARD, "limit": limit})
                for n in range(1, KONGS + 1):
                    r.kong(f"k{n}", cfg, workers=2, wait=False)
                for n in range(1, KONGS + 1):
                    r.wait_kong(f"k{n}")
                time.sleep(4)
                for case in cases:
                    for seed in range(1, a.seeds + 1):
                        try:
                            add(one(r, limit, case, seed, a.seconds, a.load))
                        except Exception as e:  # e.g. "load generator is late": a failed run, not a skipped one
                            print(traceback.format_exc(), file=sys.stderr, flush=True)
                            add(dict(limit=limit, case=case, seed=seed, why=[str(e).splitlines()[0][:200]]))
                        time.sleep(2)
        except Exception as e:
            print(traceback.format_exc(), file=sys.stderr, flush=True)
            add(dict(limit=limit, case="setup", seed=0, why=[str(e).splitlines()[0][:200]]))
    table(rows)
    print(f"invalid runs (real load): {sum(q.get('invalid', False) for q in rows)} of {len(rows)}")
    sys.exit(any(q["why"] for q in rows))


if __name__ == "__main__":
    main()
