"""Pure scoring for the e2e runs. No plugin metric is used here."""
import heapq, random


def peak(spans):
    """Most spans open at once. A span that ends at t frees its slot before one that starts at t."""
    now = top = 0
    for _, step in sorted([(a, 1) for a, _ in spans] + [(b, -1) for _, b in spans]):
        now += step
        top = max(top, now)
    return top


def split_problem(own, others, limit, extra):
    """One node cannot reach Redis (its spans: own). Only it may go over the limit, with at most `extra`
    slots: it alone may hold the slots it had. The others together never may. Returns the first breach or None."""
    a = b = 0
    marks = [(t, s, 1, 0) for x, y in own for t, s in ((x, 1), (y, -1))] + [(t, s, 0, 1) for x, y in others for t, s in ((x, 1), (y, -1))]
    for t, step, mine, theirs in sorted(marks):
        a, b = a + step * mine, b + step * theirs
        if b > limit:
            return f"the others have {b} > {limit} at {t:.3f}"
        if a + b > limit and a > extra:
            return f"{a + b} > {limit} and the cut node has {a} > {extra} of them at {t:.3f}"
    return None


def strict_from(over, wrote, settle, drain):
    """When the plain limit holds again after a cut node is connected at `over`: `drain` s after its first write to
    Redis (then the others know of its slots and give theirs back), and never later than `settle` s after `over`."""
    return over + settle if wrote is None else min(over + settle, wrote + drain)


def last_over(spans, limit, t0):
    """The last time from t0 on when more than `limit` spans were open, or None."""
    now, last = 0, None
    for t, step in sorted([(a, 1) for a, _ in spans] + [(b, -1) for _, b in spans]):
        if now > limit and t >= t0:
            last = t
        now += step
    return last


def write_after(values, t):
    """Seconds from t to the first sync after it. values: `last` of the pool hash (Redis time in ms) as polled."""
    late = [int(v) / 1000 for v in values if v.isdigit() and int(v) / 1000 > t]
    return round(min(late) - t, 3) if late else None


def exact_reject_ratio(arrivals, service, limit, hold, seed=0):
    """Share of 429 from one perfect shared counter on the same schedule.
    Same waiting rule as the plugin: try again every 10-50 ms until `hold` seconds are over."""
    rnd = random.Random(seed)
    events = [(t, n, "try", s, t + hold) for n, (t, s) in enumerate(zip(arrivals, service))]
    heapq.heapify(events)
    n, busy, rejected = len(events), 0, 0
    total = n
    while events:
        t, _, kind, s, deadline = heapq.heappop(events)
        n += 1
        if kind == "end":
            busy -= 1
        elif busy < limit:
            busy += 1
            heapq.heappush(events, (t + s, n, "end", 0, 0))
        elif t < deadline:
            heapq.heappush(events, (min(deadline, t + rnd.uniform(0.010, 0.050)), n, "try", s, deadline))
        else:
            rejected += 1
    return rejected / total if total else 0.0


def check(client, kong, backend, limit_at, explained={}):
    """Match every request in the three logs. Returns a list of problems; empty means pass.
    client: id -> (sent, done, status). kong, backend: id -> (start, end). limit_at: allowed peak.
    explained: id -> the other status this one request must have (never a whole scenario)."""
    bad = []
    if not client or not kong or not backend:
        return ["a log is empty: client %d, kong %d, backend %d" % (len(client), len(kong), len(backend))]
    for i, (_, _, status) in client.items():
        reached = i in backend
        if i in explained:
            if status != explained[i]:
                bad.append(f"{i}: status {status}, expected {explained[i]}")
        elif status == 429 and (reached or i in kong):
            bad.append(f"{i}: 429 but it reached the backend")
        elif status == 200 and not (reached and i in kong):
            bad.append(f"{i}: 200 but no kong or backend record")
        elif status not in (200, 429):
            bad.append(f"{i}: unexpected status {status}")
    for name, log in (("kong", kong), ("backend", backend)):
        for i in log.keys() - client.keys():
            bad.append(f"{i}: in the {name} log but the client never sent it")
        for i, (a, b) in log.items():
            if a is None or b is None or b < a:
                bad.append(f"{i}: broken {name} span {a}..{b}")
    whole = [s for s in kong.values() if None not in s]
    if peak(whole) > limit_at:
        bad.append(f"peak {peak(whole)} > {limit_at}")
    return bad
