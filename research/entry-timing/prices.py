"""Daily Yahoo history (split-adjusted closes, plus split and dividend events) for every offer ticker and benchmark."""
import json, site, sys, time, warnings
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
sys.path.append(site.getusersitepackages()); warnings.filterwarnings("ignore")
import requests
HERE = Path(__file__).resolve().parent


def fetch(t):
    f = HERE / "prices" / (t + ".json")
    if f.exists(): return t, "cached"
    for a in range(4):
        r = requests.get("https://query1.finance.yahoo.com/v8/finance/chart/" + t, timeout=30, headers={"User-Agent": "Mozilla/5.0"},
                         params=dict(period1=946684800, period2=int(time.time()), interval="1d", events="div,split"))
        if r.status_code == 200 and r.json()["chart"]["result"]:
            f.write_text(r.text); return t, "ok"
        if r.status_code == 404: return t, "missing"
        time.sleep(4 * (a + 1))
    return t, "failed %s" % r.status_code


offers = json.loads((HERE / "offers_raw.json").read_text())
names = sorted({t for o in offers for t in o["tickers"][:1]} | {"SPY", "IWM", "VTI"})
with ThreadPoolExecutor(4) as ex: res = list(ex.map(fetch, names))
print(len(res), "ok", sum(s in ("ok", "cached") for _, s in res), "| not ok:", [r for r in res if r[1] not in ("ok", "cached")])
