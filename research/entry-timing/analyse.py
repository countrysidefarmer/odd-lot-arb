"""Stage 3: when is the best time to buy an odd-lot tender? Same offers at every entry date, delisting caveat applies."""
import json, sys, site
from bisect import bisect_left, bisect_right
from collections import Counter
from datetime import datetime, date, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo
sys.path.append(site.getusersitepackages())
import numpy as np
from scipy import stats
HERE = Path(__file__).resolve().parent
NY = ZoneInfo("America/New_York")
COST_BP = 10  # half-spread and commission on the way in, applied to every entry date alike


class Px:
    def __init__(s, t):
        r = json.loads((HERE / "prices" / (t + ".json")).read_text())["chart"]["result"][0]
        q = r["indicators"]["quote"][0]
        rows = [(datetime.fromtimestamp(x, NY).date(), c, v or 0) for x, c, v in zip(r.get("timestamp", []), q["close"], q["volume"]) if c]
        s.d = [x[0] for x in rows]; s.c = np.array([x[1] for x in rows]); s.v = np.array([x[2] for x in rows])
        ev = r.get("events", {})
        s.split = [(datetime.fromtimestamp(e["date"], NY).date(), e["numerator"] / e["denominator"]) for e in ev.get("splits", {}).values()]
        s.div = [(datetime.fromtimestamp(e["date"], NY).date(), e["amount"]) for e in ev.get("dividends", {}).values()]
    def fac(s, d): return float(np.prod([f for x, f in s.split if x > d])) if s.split else 1.0
    def raw(s, i): return s.c[i] * s.fac(s.d[i])
    def divs(s, i, j): return sum(a for x, a in s.div if s.d[i] < x <= s.d[j])  # Yahoo dividends are split-adjusted, like closes
    def on_or_after(s, d): return bisect_left(s.d, d)
    def on_or_before(s, d): return bisect_right(s.d, d) - 1


def first_close(px, accepted):
    t = datetime.fromisoformat(accepted[:19]).replace(tzinfo=ZoneInfo("UTC")).astimezone(NY)
    return px.on_or_after(t.date() if t.hour < 16 else t.date() + timedelta(days=1))


def build(verbose=True):
    rows = json.loads((HERE / "extracted.json").read_text()); raw = {o["orig"]["acc"]: o for o in json.loads((HERE / "offers_raw.json").read_text())}
    fix = json.loads((HERE / "overrides.json").read_text()) if (HERE / "overrides.json").exists() else {}
    mkt = {k: Px(k) for k in ("SPY", "IWM")}
    why, out = Counter(), []
    for r in rows:
        r.update(fix.get(r["acc"], {}))
        if "exts" in r: r["amend"] = [(f, ["ext " + e]) for f, e in r["exts"]]
        def drop(x): why[x] += 1
        if r.get("drop"): drop("manual: " + r["drop"].split(":")[0]); continue
        if r["status"] != "ok": drop(r["status"]); continue
        if not r["odd_lot"]: drop("no odd-lot priority"); continue
        if r["nav"]: drop("NAV-priced fund"); continue
        if "hi" not in r: drop("no price found"); continue
        if "expiry0" not in r: drop("no expiry found"); continue
        if not r["quotes"]: drop("no quoted share price to verify against"); continue
        try: px = Px(r["ticker"])
        except FileNotFoundError: drop("no price history"); continue
        good = False
        for d, q in r["quotes"]:
            i = px.on_or_before(date.fromisoformat(d))
            if i >= 0 and (date.fromisoformat(d) - px.d[i]).days <= 5 and any(0 <= j < len(px.d) and abs(px.raw(j) / q - 1) < .03 for j in (i, i - 1)): good = True
        if not good: drop("price history does not match filing quote"); continue
        exp0 = date.fromisoformat(r["expiry0"])
        i0 = first_close(px, r["accepted"])
        term = r.get("term_date") or (r["term"][0][1] if r.get("term") and not r["clear_cands"] and not r.get("not_terminated") else None)
        it = first_close(px, term) if term else None
        # Expiry as an investor knew it at each close: extensions count only once filed.
        exts = sorted((date.fromisoformat(f), date.fromisoformat(n.split()[1])) for f, ns in r["amend"] for n in ns if n.startswith("ext"))
        exp = exp0
        for f, e in exts:
            if f < exp and e > exp: exp = e
        ie = px.on_or_after(exp)          # expiry session as known the day before
        if ie >= len(px.d) or i0 >= ie - 5: drop("window incomplete or not yet expired"); continue
        final = date.fromisoformat(r["expiry"])
        lo, hi = r["lo"], r["hi"]
        # An amended price announced before the late entry changes terms from then on.
        rep = [(date.fromisoformat(a), x, y) for a, x, y in r.get("reprice", [])]
        # Known before entry: is the offer for this share class, and above the pre-filing price?
        q0 = r["quotes"][0][1]; near = [q for _, q in r["quotes"] if any(abs(px.raw(j) / q - 1) < .03 for j in range(max(0, i0 - 4), i0 + 1))]
        base = near[0] if near else px.raw(max(0, i0 - 1))
        if hi / base > 1.8: drop("price implies another security (e.g. preferred)"); continue
        if hi < base: drop("offer below market when filed"); continue
        clear = r.get("clear")
        if term or r.get("unconfirmed"): clear = None
        elif clear is None:
            late_c = [v for f, p, v in r["clear_cands"] if v >= lo * .999]
            if lo == hi and not rep: clear = Counter(late_c).most_common(1)[0][0] if late_c else hi
            elif r["clear_cands"]:
                L, H = min([lo] + [x for _, x, _ in rep]), max([hi] + [y for _, _, y in rep])
                c = [v for _, p, v in r["clear_cands"] if L * .999 <= v <= H * 1.001]
                if c: clear = Counter(c).most_common(1)[0][0]
        # Everything below is in today's split-adjusted units, so a split while the offer is open is harmless.
        u = px.fac(px.d[i0]); u = u * px.fac(date.fromisoformat(near and r["quotes"][0][0] or r["filed"])) / u
        lo, hi, rep = lo / u, hi / u, [(a, x / u, y / u) for a, x, y in rep]
        if clear is not None: clear /= u
        out.append(dict(units=u, r=r, px=px, i0=i0, ie=ie, it=it, clear=clear, lo=lo, hi=hi, rep=rep, term=bool(term), final=final,
                        adv=float(np.median(px.c[max(0, i0 - 60):i0] * px.v[max(0, i0 - 60):i0])) if i0 > 5 else 0, mkt=mkt,
                        tc=min((first_close(px, p["accepted"]) for p in raw[r["acc"]]["pre"] if p["form"] == "SC TO-C" and (date.fromisoformat(r["filed"]) - date.fromisoformat(p["filed"])).days <= 30), default=None)))
    if verbose:
        print("screen:", len(rows), "candidates;", dict(why.most_common())); print("usable", len(out), "| known payoff", sum(o["clear"] is not None for o in out), "| terminated", sum(o["term"] for o in out))
    return out


def seg(o, i, j, bench=None):
    """Total return i->j on the stock (raw prices + dividends), minus the benchmark if given."""
    p = o["px"]; r = (p.c[j] + p.divs(i, j)) / p.c[i] - 1
    if bench:
        b = o["mkt"][bench]; a, z = b.on_or_before(p.d[i]), b.on_or_before(p.d[j]); r -= (b.c[z] + b.divs(a, z)) / b.c[a] - 1
    return r


def boot(x, g, n=4000, seed=1):
    """Bootstrap whole calendar months, since offers open at the same time share market moves."""
    x, g = np.asarray(x), np.asarray(g); u, inv = np.unique(g, return_inverse=True)
    s, c = np.bincount(inv, x), np.bincount(inv); k = np.random.default_rng(seed).integers(0, len(u), (n, len(u)))
    m = s[k].sum(1) / c[k].sum(1); return np.percentile(m, [2.5, 97.5])


def cluster_p(x, g):
    x, g = np.asarray(x), np.asarray(g); u, inv = np.unique(g, return_inverse=True)
    if len(u) < 5: return np.nan
    e = np.bincount(inv, x - x.mean()); se = np.sqrt((e ** 2).sum() * len(u) / (len(u) - 1)) / len(x)
    return 2 * stats.t.sf(abs(x.mean() / se), len(u) - 1)


def line(label, x, g):
    x = np.asarray(x)
    if len(x) < 8: return "%-34s n=%d (too few)" % (label, len(x))
    ci = boot(x, g); w = stats.wilcoxon(x).pvalue if np.any(x) else 1
    return "%-34s n=%3d mean %+6.2f%% [%+.2f, %+.2f] med %+6.2f%% win %3.0f%% p=%.4f rank-p=%.4f trim10 %+.2f%%" % (
        label, len(x), x.mean() * 100, ci[0] * 100, ci[1] * 100, np.median(x) * 100, (x > 0).mean() * 100, cluster_p(x, g), w, stats.trim_mean(x, .1) * 100)


ENTRIES = [("filing close", "s", 0), ("+1 day", "s", 1), ("+3 days", "s", 3), ("+5 days", "s", 5), ("10 before expiry", "e", 10), ("5 before", "e", 5), ("3 before", "e", 3), ("2 before", "e", 2), ("1 before", "e", 1)]
def idx(o, e): return o["i0"] + e[2] if e[1] == "s" else o["ie"] - e[2]


def top_at(o, i, k=2):
    """Top (k=2) or bottom (k=1) of the price range as announced by close i."""
    v = o["hi"] if k == 2 else o["lo"]
    for z in o["rep"]:
        if z[0] <= o["px"].d[i]: v = z[k]
    return v


C = COST_BP / 1e4
def pnl(o, i, rule="top"):
    """Net return from buying at close i, or 0 if the rule says skip, or None if the payoff was never confirmed.
    rule 'top': buy if below the top of the range. rule 'floor': buy only if below the bottom of the range."""
    p = o["px"]
    if o["clear"] is None and not o["term"]: return None
    if o["term"] and min(o["it"], len(p.d) - 1) <= i: return 0.0
    if p.c[i] * (1 + C) >= top_at(o, i, 2 if rule == "top" else 1): return 0.0
    if o["term"] and o["it"] < o["ie"]: return seg(o, i, min(o["it"], len(p.d) - 1)) - 2 * C
    last = o["ie"] - 1
    if i < last and p.c[last] > top_at(o, last): return seg(o, i, last) - 2 * C       # better to sell than tender
    if o["term"]: return seg(o, i, min(o["it"], len(p.d) - 1)) - 2 * C
    j = p.on_or_before(o["final"]); return (o["clear"] + p.divs(i, max(i, j))) / p.c[i] - 1 - C


def usd(o, i, rule="top"): return 99 * o["units"] * o["px"].c[i] * pnl(o, i, rule)


if __name__ == "__main__":
    O = build(); month = lambda o: o["r"]["filed"][:7]
    late = lambda o: o["ie"] - 1
    alive = [o for o in O if not (o["it"] is not None and o["it"] <= late(o))]; g = [month(o) for o in alive]
    print("\nA. PRICE DRIFT, filing close -> day before expiry (positive = early buyer paid less). Needs no payoff assumption.")
    for b in (None, "SPY", "IWM"): print(line("raw" if not b else "minus " + b, [seg(o, o["i0"], late(o), b) for o in alive], g))
    T = [o for o in alive if o["tc"] is not None and o["tc"] < o["i0"]]
    print(line("pre-announced: first news->filing", [seg(o, o["tc"], o["i0"], "IWM") for o in T], [month(o) for o in T]))
    print(line("day before filing -> filing close", [seg(o, o["i0"] - 1, o["i0"], "IWM") for o in alive], g))
    print("   by step, minus IWM, Holm-adjusted over the 8 steps"); steps, ps = [], []
    for a, b in zip(ENTRIES, ENTRIES[1:]):
        S = [o for o in alive if idx(o, a) < idx(o, b)]; x = [seg(o, idx(o, a), idx(o, b), "IWM") for o in S]; gg = [month(o) for o in S]
        steps.append(line("%s -> %s" % (a[0], b[0]), x, gg)); ps.append(cluster_p(x, gg))
    adj = np.empty(len(ps)); m = 0
    for k, j in enumerate(np.argsort(ps)): m = max(m, min(1, ps[j] * (len(ps) - k))); adj[j] = m
    for s, p in zip(steps, adj): print("  ", s, "holm=%.3f" % p)
    P = [o for o in O if pnl(o, o["i0"]) is not None]; g = [month(o) for o in P]
    for rule, title in (("top", "B. BUY IF BELOW THE TOP PRICE"), ("floor", "C. BUY ONLY IF BELOW THE BOTTOM PRICE (or the fixed price)")):
        print("\n%s: %d offers, %d terminated, net of %dbp each way" % (title, len(P), sum(o["term"] for o in P), COST_BP))
        for e in ENTRIES:
            S = [o for o in P if pnl(o, idx(o, e), rule) != 0]; x = [pnl(o, idx(o, e), rule) for o in S]; tot = sum(usd(o, idx(o, e), rule) for o in S)
            d = np.mean([o["ie"] - idx(o, e) for o in S])
            print(line(e[0], x, [month(o) for o in S]), "| $%.0f/trade $%.0f total worst %.0f%% sd %.1f%% %.0f sessions %.2f%%/session" % (tot / len(S), tot, min(x) * 100, np.std(x) * 100, d, np.mean(x) * 100 / d))
        print(line("  PAIRED % filing - 1 before", [pnl(o, o["i0"], rule) - pnl(o, late(o), rule) for o in P], g))
        dd = [usd(o, o["i0"], rule) - usd(o, late(o), rule) for o in P]; ci = boot(dd, g)
        print("  PAIRED $ per offer filing - 1 before: mean $%.1f [%.1f, %.1f] p=%.4f" % (np.mean(dd), *ci, cluster_p(dd, g)))
        ps = [cluster_p([pnl(o, idx(o, e), rule) - pnl(o, late(o), rule) for o in P], g) for e in ENTRIES[:-1]]
        print("  each entry vs 1-before, raw p:", ["%s %.3f" % (e[0], p) for e, p in zip(ENTRIES, ps)])
    print("\nD. ROBUSTNESS")
    cuts = [("2001-2012", lambda o: o["r"]["filed"] < "2013"), ("2013-2019", lambda o: "2013" <= o["r"]["filed"] < "2020"), ("2020-2026", lambda o: o["r"]["filed"] >= "2020"),
            ("fixed price", lambda o: o["lo"] == o["hi"]), ("Dutch auction", lambda o: o["lo"] != o["hi"]), ("ADV < $5m", lambda o: o["adv"] < 5e6), ("ADV >= $5m", lambda o: o["adv"] >= 5e6)]
    for n, f in cuts:
        S = [o for o in P if f(o)]; print(line("paired  " + n, [pnl(o, o["i0"]) - pnl(o, late(o)) for o in S], [month(o) for o in S]))
        S = [o for o in alive if f(o)]; print(line("drift   " + n, [seg(o, o["i0"], late(o), "IWM") for o in S], [month(o) for o in S]))
        for rule in ("top", "floor"):
            S = [o for o in P if f(o) and pnl(o, late(o), rule) != 0]; print(line("  1-before %s  %s" % (rule, n), [pnl(o, late(o), rule) for o in S], [month(o) for o in S]))
