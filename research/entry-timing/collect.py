"""Collect odd-lot tender offers from EDGAR. Everything is cached, so reruns resume.

  collect.py index   search index + filing histories (generic client name)
  collect.py docs    offer documents and amendments (SEC requires a contact: set SEC_CONTACT)
"""
import hashlib, json, os, site, sys, threading, time, warnings
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from pathlib import Path
sys.path.append(site.getusersitepackages())
warnings.filterwarnings("ignore")
import requests

HERE = Path(__file__).resolve().parent
CACHE = HERE / "cache"
UA = "OddLotResearch/1.0"
_lock, _next = threading.Lock(), [0.0]
RATE = 0.14  # seconds between request starts: ~7/s, below SEC's 10/s limit


def throttle():
    with _lock:
        t = max(time.time(), _next[0]); _next[0] = t + RATE
    time.sleep(max(0, t - time.time()))


def path_for(url, params):
    return CACHE / (hashlib.sha1((url + json.dumps(params, sort_keys=True)).encode()).hexdigest() + ".txt")


def get(url, ua=UA, missing_ok=False, **params):
    f = path_for(url, params)
    if f.exists(): return f.read_text(errors="replace")
    status = None
    for a in range(6):
        throttle()
        try: r = requests.get(url, params=params, headers={"User-Agent": ua}, timeout=60)
        except requests.RequestException as e: status = repr(e)[:80]; time.sleep(2 * (a + 1)); continue
        status = r.status_code
        if status == 200:
            t = f.with_suffix(".part"); t.write_text(r.text, errors="replace"); t.replace(f); return r.text
        if status == 403: raise RuntimeError("403 from SEC: " + url)
        if status == 404 and missing_ok: f.write_text(""); return ""
        time.sleep(2 * (a + 1))
    raise RuntimeError("%s %s" % (status, url))


def search_window(w):
    a, b, q = w
    hits, off = {}, 0
    while True:
        p = dict(q=q, forms="SC TO-I", dateRange="custom", startdt=a, enddt=b)
        if off: p["from"] = off
        h = json.loads(get("https://efts.sec.gov/LATEST/search-index", **p))["hits"]
        for x in h["hits"]: hits[x["_id"]] = x["_source"]
        off += 100
        if off >= h["total"]["value"] or not h["hits"]: return hits


def submissions(cik):
    d = json.loads(get("https://data.sec.gov/submissions/CIK%s.json" % cik.zfill(10)))
    blocks = [d["filings"]["recent"]] + [json.loads(get("https://data.sec.gov/submissions/" + f["name"])) for f in d["filings"]["files"]]
    rows = [dict(form=b["form"][i], acc=b["accessionNumber"][i], filed=b["filingDate"][i], accepted=b["acceptanceDateTime"][i])
            for b in blocks for i in range(len(b["form"])) if b["form"][i].startswith("SC TO") or b["form"][i] == "8-K"]
    return cik, dict(name=d["name"], tickers=d["tickers"], exchanges=d["exchanges"], sic=d.get("sicDescription"), rows=rows)


def index():
    qs = (("01-01", "03-31"), ("04-01", "06-30"), ("07-01", "09-30"), ("10-01", "12-31"))
    wins = [("%d-%s" % (y, a), "%d-%s" % (y, b), q) for y in range(2001, 2027) for a, b in qs for q in ('"odd lot"', '"odd lots"')]
    hits = {}
    with ThreadPoolExecutor(8) as ex:
        for h in ex.map(search_window, wins): hits.update(h)
    ciks = {}
    for s in hits.values():
        for c in s["ciks"]: ciks.setdefault(str(int(c)), set()).add(s["adsh"])
    print("hits", len(hits), "companies", len(ciks), flush=True)
    D = date.fromisoformat
    out, noticker = [], []
    with ThreadPoolExecutor(8) as ex: subs = list(ex.map(submissions, sorted(ciks)))
    for cik, sub in subs:
        orig = [r for r in sub["rows"] if r["form"] == "SC TO-I"]
        dates = [D(r["filed"]) for r in sub["rows"] if r["acc"] in ciks[cik]]
        for r in orig:
            d = D(r["filed"])
            if not any(0 <= (h - d).days <= 90 for h in dates): continue
            if not sub["tickers"]:
                noticker.append(dict(cik=cik, name=sub["name"], sic=sub["sic"], filed=r["filed"])); continue
            end = min([(d + timedelta(days=150)).isoformat()] + [o["filed"] for o in orig if o["filed"] > r["filed"]])
            am = [x for x in sub["rows"] if x["form"] == "SC TO-I/A" and r["filed"] <= x["filed"] <= end]
            pre = [x for x in sub["rows"] if x["form"] in ("SC TO-C", "8-K") and 0 <= (d - D(x["filed"])).days <= 45]
            out.append(dict(cik=cik, name=sub["name"], tickers=sub["tickers"], exchanges=sub["exchanges"], sic=sub["sic"],
                            orig=r, amend=sorted(am, key=lambda x: x["accepted"]), pre=pre))
    (HERE / "offers_raw.json").write_text(json.dumps(out))
    (HERE / "noticker.json").write_text(json.dumps(noticker))
    print("offers with a live ticker", len(out), "| without (delisted or never listed)", len(noticker))


def docs():
    ua = "OddLotResearch " + os.environ["SEC_CONTACT"]
    urls = ["https://www.sec.gov/Archives/edgar/data/%s/%s.txt" % (o["cik"], r["acc"])
            for o in json.loads((HERE / "offers_raw.json").read_text()) for r in [o["orig"]] + o["amend"]]
    todo = [u for u in urls if not path_for(u, {}).exists()]
    print("documents", len(urls), "to fetch", len(todo), flush=True)
    with ThreadPoolExecutor(8) as ex:
        def one(u):
            try: get(u, ua=ua, missing_ok=True); return None
            except RuntimeError as e: return str(e)
        bad = []
        for n, e in enumerate(ex.map(one, todo), 1):
            if e: bad.append(e)
            if n % 200 == 0: print(n, "/", len(todo), flush=True)
    print("done; failed:", bad)


if __name__ == "__main__": {"index": index, "docs": docs}[sys.argv[1]]()
