"""Stage 2: offer terms, final expiry, outcome and the filing's own quoted share price, from cached EDGAR documents."""
import hashlib, html, json, re, sys
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, date, timedelta
from pathlib import Path
HERE = Path(__file__).resolve().parent
MON = r"(?:January|February|March|April|May|June|July|August|September|October|November|December)"
DATE = r"(" + MON + r"\s+\d{1,2}\s*,\s*\d{4})"
USD = r"(?:US|U\.S\.)?\s*\$\s*(\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d{1,4}(?:\.\d{1,4})?)(?!\d|,\d|\s*(?:million|billion))"
F = re.I


def num(s): return float(s.replace(",", ""))
def pdate(s):
    try: return datetime.strptime(re.sub(r"\s*,\s*", ", ", re.sub(r"\s+", " ", s)).title(), "%B %d, %Y").date()
    except ValueError: return None


def docs(cik, acc):
    f = HERE / "cache" / (hashlib.sha1(("https://www.sec.gov/Archives/edgar/data/%s/%s.txt" % (cik, acc) + "{}").encode()).hexdigest() + ".txt")
    if not f.exists(): return None
    out = []
    for m in re.finditer(r"<DOCUMENT>\s*<TYPE>([^\n<]*)(.*?)</DOCUMENT>", f.read_text(errors="replace"), re.S):
        typ, body = m.group(1).strip().upper(), m.group(2)
        if re.search(r"\.(jpg|gif|pdf|zip|xls\w*)\s", body[:400], F) or typ.startswith(("GRAPHIC", "EXCEL", "ZIP", "XML", "EX-101")): continue
        t = html.unescape(re.sub(r"<[^>]+>", " ", body)).replace("\u200b", "")
        t = re.sub(r"[\u2010-\u2015]", "-", re.sub(r"[\u2018\u2019]", "'", re.sub(r"[\u201c\u201d]", '"', t)))
        t = re.sub(r"\s+", " ", t); t = re.sub(r"\s+,", ",", t); t = re.sub(r"\$\s+", "$", t)
        out.append((typ, t))
    return out


PS = r"(?:\s*(?:net\s+)?(?:per|a|for\s+each)\s+(?:\w+\s+){0,4}?(?:share|unit|ADS|security))"
RANGES = [re.compile(p, F) for p in (
    r"not\s+(?:greater|more|higher)\s+than\s+" + USD + r".{0,60}?(?:nor|and|or|but|,)\s+(?:not\s+)?less\s+than\s+" + USD,
    r"not\s+(?:less|lower)\s+than\s+" + USD + r".{0,60}?(?:nor|and|or|but|,)\s+(?:not\s+)?(?:greater|more|higher)\s+than\s+" + USD,
    r"(?:between|from|range\s+of)\s+" + USD + PS + r"?\s*(?:and|to|-|through)\s*" + USD,
    USD + r"\s+(?:to|-)\s+" + USD + PS)]
FIXED = [re.compile(p, F) for p in (
    r"(?:purchase\s+price|price|at)\s+(?:of|equal\s+to)?\s*" + USD + PS, USD + PS)]
NAV = re.compile(r"(?:\d{1,3}(?:\.\d+)?\s*(?:%|percent)\s+of\s+(?:the\s+)?[\w' ]{0,30}|equal\s+to\s+(?:the\s+|their\s+|its\s+)?[\w' ]{0,30})(?:net\s+asset\s+value|NAV\b)", F)
ODD_NO = re.compile(r"not\s+have\s+any\s+special\s+pro-?ration|odd[\s-]*lots?\s+tenders?\b[^.]{0,100}?\b(?:are|is|be)\s+(?:still\s+|also\s+)?subject\s+to\s+(?:the\s+same\s+)?pro-?ration", F)
ODD_YES = re.compile(r"(?:odd[\s-]*lots?[^.]{0,250}?(?:priority|first|not\s+be\s+subject|without\s+pro-?ration|will\s+not)|(?:first|priority)[^.]{0,250}?odd[\s-]*lot|fewer\s+than\s+100\s+shares)", F)
EXPIRY = [re.compile(p, F) for p in (
    r"expir\w*.{0,300}?\b(?:on|,)\s+(?:\w+day,?\s+)?" + DATE, r"expiration\s+(?:date|time).{0,300}?" + DATE)]
EXTEND = re.compile(r"\bexten(?:d|ds|ded|ding|sion)\b.{0,250}?\b(?:until|to|through|on)\b.{0,90}?" + DATE, F)
EXPIRED = re.compile(r"\b(?:which\s+)?expired\b.{0,140}?" + DATE, F)
QUOTE = re.compile(r"(?:on|as\s+of)\s+" + DATE + r"[^$]{0,330}?(?:last|closing|reported|sale|market)\s[^$]{0,200}?" + USD, F)
TERM = re.compile(r"(?:has|have|had)\s+(?:been\s+)?(?:terminated|withdrawn|cancell?ed)\s+(?:the\s+|its\s+)?(?:\w+\s+){0,3}?offer|(?:announc\w+|elected|decided|determined)\s+(?:\w+\s+){0,8}?(?:terminat\w+|withdr\w+|cancel\w*)\s+(?:of\s+)?(?:the\s+|its\s+)?(?:\w+\s+){0,4}?offer|offer\s+(?:has\s+been|was|is\s+(?:being|hereby))\s+(?:terminated|withdrawn|cancell?ed)", F)
RESULT = re.compile(r"accepted\s+for\s+(?:purchase|payment)|(?:final|preliminary)\s+results|(?:has|have)\s+(?:accepted|purchased)|(?:shares?|units?)\s+(?:were|have\s+been)\s+(?:validly\s+|properly\s+)?tendered", F)
CLEAR = [re.compile(p, F) for p in (
    r"accept\w*\s+(?:for\s+(?:purchase|payment)\s+)?.{0,300}?(?:at|for)\s+(?:a\s+|the\s+)?(?:final\s+)?(?:purchase\s+)?(?:price\s+)?(?:of\s+)?" + USD + PS,
    r"(?:final\s+)?(?:purchase|clearing)\s+price\s+(?:\w+\s+){0,6}?(?:of|is|was|be|at)\s+" + USD,
    r"(?:acquired|purchased|purchase).{0,200}?at\s+(?:a\s+|the\s+)?(?:final\s+)?(?:purchase\s+)?(?:price\s+)?(?:of\s+)?" + USD + PS,
    r"at\s+(?:a\s+|the\s+)?(?:final\s+)?(?:purchase\s+)?price\s+of\s+" + USD)]


def one(o):
    r = dict(cik=o["cik"], name=o["name"], ticker=o["tickers"][0], exch=(o["exchanges"] or [None])[0], sic=o["sic"], acc=o["orig"]["acc"],
             filed=o["orig"]["filed"], accepted=o["orig"]["accepted"], status="ok")
    D = docs(o["cik"], r["acc"])
    if D is None: return dict(r, status="not_downloaded")
    if not D: return dict(r, status="no_document")
    alltext = " ".join(t for _, t in D)
    # The Offer to Purchase: longest exhibit (a)(1), else longest document.
    a1 = [t for ty, t in D if re.search(r"EX-99\W*\(?A\)?\W*\(?1\)?|EX-99\.1", ty)]
    otp = max(a1 or [t for _, t in D], key=len)
    if len(otp) < 20000: otp = max((t for _, t in D), key=len)
    r["odd_lot"] = bool(ODD_YES.search(alltext)) and not ODD_NO.search(alltext)
    head = otp[:9000]
    r["nav"] = bool(NAV.search(head))
    r["note_like"] = bool(re.search(r"offer\s+to\s+(?:purchase|exchange|repurchase)[^.]{0,160}?(?:notes|debentures|warrants|options|preferred|depositary\s+shares\s+of)", otp[:1800], F))
    for p, swap in zip(RANGES, (1, 0, 0, 0)):
        m = p.search(head)
        if m:
            a, b = num(m.group(1)), num(m.group(2))
            if 0 < min(a, b) and max(a, b) / min(a, b) < 2 and a != b: r["lo"], r["hi"] = min(a, b), max(a, b); break
    if "hi" not in r:
        for p in FIXED:
            v = [num(m.group(1)) for m in p.finditer(head) if num(m.group(1)) > 0.05]
            if v: r["lo"] = r["hi"] = v[0]; break
    filed = date.fromisoformat(r["filed"])
    for p in EXPIRY:
        ds = [pdate(m.group(1)) for m in p.finditer(otp[:15000])]
        ds = [d for d in ds if d and filed + timedelta(days=10) <= d <= filed + timedelta(days=120)]
        if ds: r["expiry0"] = ds[0].isoformat(); break
    q = []
    for m in QUOTE.finditer(otp):
        d = pdate(m.group(1))
        if d and timedelta(0) <= filed - d <= timedelta(days=12): q.append((d.isoformat(), num(m.group(2))))
    r["quotes"] = q[:6]
    # Amendments
    fin = date.fromisoformat(r["expiry0"]) if "expiry0" in r else None
    r["amend"] = []; r["clear_cands"] = []
    lo, hi = r.get("lo"), r.get("hi")
    for a in o["amend"]:
        A = docs(o["cik"], a["acc"])
        if not A: continue
        fd = date.fromisoformat(a["filed"]); note = []
        # Press releases and the amendment body; skip re-filed full Offers to Purchase for outcome language.
        short = [t for _, t in A if len(t) < 60000]
        for t in short:
            for p in (EXTEND, EXPIRED):
                for m in p.finditer(t):
                    d = pdate(m.group(1))
                    if d and fin and fin < d <= fin + timedelta(days=60) and (p is EXTEND and fd <= d + timedelta(days=10) or p is EXPIRED and fd >= d): fin = d; note.append("ext " + d.isoformat())
            m = TERM.search(t)
            if m:
                s = t[max(0, m.start() - 80):m.end() + 120]
                r.setdefault("term", []).append((a["filed"], a["accepted"], s))
            # A revised price range or price
            if fin and fd < fin:
                for p in RANGES[:2]:
                    for m in p.finditer(t):
                        if not re.search(r"increas|amend|rais|revis|chang|reduc|lower", t, F): break
                        x, y = sorted((num(m.group(1)), num(m.group(2))))
                        if lo and (x, y) != (lo, hi) and 0.5 < y / hi < 2: (r.setdefault("reprice", []).append((a["filed"], x, y)) if [a["filed"], x, y] not in [list(z) for z in r.get("reprice", [])] else None)
            if fin and fd >= fin and RESULT.search(t):
                for i, p in enumerate(CLEAR):
                    for m in p.finditer(t):
                        v = num(m.group(1))
                        if lo and lo * .8 <= v <= hi * 1.25: r["clear_cands"].append((a["filed"], i, v))
                        if i == 0 and lo and lo * .8 <= v <= hi * 1.25: r.setdefault("evidence", []).append((a["filed"], v, m.group(0)[-170:]))
        r["amend"].append((a["filed"], note))
    if fin: r["expiry"] = fin.isoformat()
    return r


if __name__ == "__main__":
    offers = json.loads((HERE / "offers_raw.json").read_text())
    with ProcessPoolExecutor(6) as ex: rows = list(ex.map(one, offers, chunksize=4))
    (HERE / "extracted.json").write_text(json.dumps(rows, indent=0))
    ok = [r for r in rows if r["status"] == "ok"]
    c = lambda f: sum(bool(f(r)) for r in ok)
    print("rows", len(rows), "ok", len(ok), "odd", c(lambda r: r["odd_lot"]), "nav", c(lambda r: r["nav"]), "price", c(lambda r: "hi" in r),
          "expiry", c(lambda r: "expiry" in r), "quote", c(lambda r: r["quotes"]), "clear", c(lambda r: r["clear_cands"]), "term", c(lambda r: r.get("term")), "reprice", c(lambda r: r.get("reprice")))
