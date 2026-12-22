from __future__ import annotations

import html as html_lib
import json
import os
import pathlib
import re


import sys
import time
from datetime import date, datetime, timedelta


import requests

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

EDGAR_SEARCH_URL = "https://efts.sec.gov/LATEST/search-index"
EDGAR_ARCHIVES = "https://www.sec.gov/Archives/edgar/data"
YAHOO_CHART_URL = "https://query1.finance.yahoo.com/v8/finance/chart/{ticker}"

VALID_EXCHANGES = {"NYQ", "NMS", "NGM", "NCM", "ASE"}
EXCHANGE_DISPLAY = {
    "NYQ": "NYSE",
    "NMS": "NASDAQ",
    "NGM": "NASDAQ",
    "NCM": "NASDAQ",
    "ASE": "AMEX",
}

# Price patterns (tried in order; first match wins)
_RANGE_TO = re.compile(
    r"(?:US)?\$\s*(\d{1,4}(?:\.\d{1,2})?)\s+to\s+(?:US)?\$\s*(\d{1,4}(?:\.\d{1,2})?)\s+per\s+[Ss]hare",
    re.IGNORECASE,
)
_RANGE_NOT_GT = re.compile(
    r"not\s+(?:greater|more)\s+than\s+(?:US)?\$\s*(\d{1,4}(?:\.\d{1,2})?)"
    r"(?:\s+per\s+[\w ]{1,40}?)?,?\s+(?:nor|and|or)\s+(?:not\s+)?less\s+than\s+(?:US)?\$\s*(\d{1,4}(?:\.\d{1,2})?)",
    re.IGNORECASE,
)
_RANGE_NOT_LT = re.compile(
    r"not\s+less\s+than\s+(?:US)?\$\s*(\d{1,4}(?:\.\d{1,2})?)(?:\s+per\s+[\w ]{1,40}?)?"
    r",?\s+(?:nor|and|or)\s+(?:not\s+)?(?:greater|more)\s+than\s+(?:US)?\$\s*(\d{1,4}(?:\.\d{1,2})?)",
    re.IGNORECASE,
)
_RANGE_BETWEEN = re.compile(
    r"between\s+(?:US)?\$\s*(\d{1,4}(?:\.\d{1,2})?)\s+and\s+(?:US)?\$\s*(\d{1,4}(?:\.\d{1,2})?)"
    r"\s+per\s+[Ss]hare",
    re.IGNORECASE,
)
_FIXED = re.compile(
    r"(?:US)?\$\s*(\d{1,4}(?:\.\d{1,2})?)\s+per\s+[Ss]hare",
    re.IGNORECASE,
)
# Month name group reused across patterns
_MONTH = (r"(?:January|February|March|April|May|June|July|August|"
          r"September|October|November|December)")
_DATE_GROUP = r"({month}\s+\d{{1,2}}\s*,\s*\d{{4}})".format(month=_MONTH)

# All patterns use .{{0,N}}? (any char, lazy) — NOT [^.] — so "5:00 P.M." dots
# don't stop the match before the date is reached.

# Pattern 1: "EXPIRE … ON [weekday,] DATE"  (handles "P.M., CITY TIME, ON DATE")
_EXPIRY = re.compile(
    r"expir\w*.{{0,300}}?\bon\s+(?:(?:Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday),?\s+)?"
    .format() + _DATE_GROUP,
    re.IGNORECASE,
)
# Pattern 2: "PRORATION PERIOD … EXPIRE … DATE"  (YEXT-style all-caps header)
_EXPIRY_PRORATION = re.compile(
    r"PRORATION\s+PERIOD.{{0,400}}?" .format() + _DATE_GROUP,
    re.IGNORECASE,
)
# Pattern 3: "Expiration Date/Time" as a defined term followed by date
_EXPIRY_DEF = re.compile(
    r"Expiration\s+(?:Date|Time).{{0,300}}?".format() + _DATE_GROUP,
    re.IGNORECASE,
)
# Pattern 4: fallback — "offer … expire … DATE" with wide window
_EXPIRY_FALLBACK = re.compile(
    r"\boffer\b.{{0,400}}?expir\w*.{{0,300}}?\bon\s+".format() + _DATE_GROUP,
    re.IGNORECASE,
)
_TICKER_RE = re.compile(r"\(([A-Z]{1,5})\)\s*\(CIK")

# NAV-based offer detection (closed-end fund tenders at % of NAV)
_NAV_OFFER_RE = re.compile(
    r"(\d{1,3}(?:\.\d+)?)\s*%\s+of\s+(?:the\s+)?(?:fund'?s?\s+)?net\s+asset\s+value",
    re.IGNORECASE,
)

# The EDGAR search only proves the words "odd lot" appear. Closed-end funds often use
# them to say odd lots get NO priority, or to describe their own bond positions.
_ODD_LOT = r"odd[\s\-\u2010-\u2015]*lots?"
_PRORATION = r"pro[\s\-\u2010-\u2015]*ration"
_NO_ODD_LOT_PRIORITY_RE = re.compile(
    r"not\s+have\s+any\s+special\s+" + _PRORATION + r"\s+provisions?\s+for\s+" + _ODD_LOT +
    r"|" + _ODD_LOT + r"\s+tenders?\b[^.]{0,100}?\b(?:are|is|be)\s+(?:still\s+|also\s+)?"
    r"subject\s+to\s+(?:the\s+same\s+)?" + _PRORATION,
    re.IGNORECASE,
)
_ODD_LOT_TENDER_RE = re.compile(
    _ODD_LOT + r"(?![\"\u201d]?\s+(?:position|size|securit|bond))", re.IGNORECASE)


def has_odd_lot_priority(html):
    """False if the filing denies odd-lot priority or only mentions odd-lot portfolio positions."""
    text = _strip_html(html)
    return not _NO_ODD_LOT_PRIORITY_RE.search(text) and bool(_ODD_LOT_TENDER_RE.search(text))


# ---------------------------------------------------------------------------
# 1. Date range
# ---------------------------------------------------------------------------

def _make_session():
    session = requests.Session()
    email_from = os.environ["SEC_CONTACT"]
    session.headers.update({
        "User-Agent": "OddLotScanner/1.0 ({})".format(email_from),
        "Accept-Encoding": "gzip, deflate",
    })
    return session


def _sec_get(session, url, **kwargs):
    """GET with retry on 429 and 500."""
    for attempt in range(4):
        time.sleep(0.15)
        resp = session.get(url, timeout=30, **kwargs)
        if resp.status_code == 429:
            time.sleep(2 ** attempt * 3)
            continue
        if resp.status_code == 500:
            wait = 2 ** attempt * 5  # 5s, 10s, 20s, 40s
            print("[WARN] EDGAR 500, retrying in {}s (attempt {}/4)".format(wait, attempt + 1),
                  file=sys.stderr)
            time.sleep(wait)
            continue
        resp.raise_for_status()
        return resp
    resp.raise_for_status()
    return resp


def search_edgar(start, end):
    session = _make_session()
    hits = []
    offset = 0
    page_size = 100

    while True:
        params = {
            "forms": "SC TO-I,SC TO-I/A",
            "dateRange": "custom",
            "startdt": start,
            "enddt": end,
            "from": offset,
        }
        resp = _sec_get(session, EDGAR_SEARCH_URL, params=params)
        data = resp.json()

        page_hits = data["hits"]["hits"]
        total = data["hits"]["total"]["value"]
        if total >= 10000:
            raise ValueError("EDGAR window exceeds pagination limit")

        hits.extend(page_hits)

        if len(hits) >= total or not page_hits:
            break

        offset += page_size
        time.sleep(0.15)

    return hits


# ---------------------------------------------------------------------------
# 3. Parse hit metadata
# ---------------------------------------------------------------------------

def parse_hit(hit):
    src = hit.get("_source", {})
    if not src:
        return None

    adsh = src.get("adsh", "")
    if not adsh:
        return None

    ciks = src.get("ciks", [])
    if not ciks:
        return None
    cik = str(int(ciks[0]))  # primary: company CIK from search metadata
    # secondary: filer CIK embedded in accession number (used when filing agent submitted)
    agent_cik = str(int(adsh.split("-")[0]))

    display_names = src.get("display_names", [])
    display = display_names[0] if display_names else ""

    m = _TICKER_RE.search(display)
    ticker = m.group(1) if m else None

    company_name = display.split(" (")[0].strip() if display else ""

    clean_adsh = adsh.replace("-", "")
    filing_link = "{}/{}/{}/".format(EDGAR_ARCHIVES, cik, clean_adsh)

    # Extract filename directly from _id ("accessionNo:filename.htm") for fallback fetching
    hit_id = hit.get("_id", "")
    direct_filename = hit_id.split(":")[-1] if ":" in hit_id else None

    filed_date_str = src.get("file_date", "")
    try:
        filed_date = datetime.strptime(filed_date_str, "%Y-%m-%d").date()
    except (ValueError, TypeError):
        filed_date = None

    return {
        "adsh": adsh,
        "clean_adsh": clean_adsh,
        "cik": cik,
        "agent_cik": agent_cik,
        "ticker": ticker,
        "company_name": company_name,
        "filing_link": filing_link,
        "direct_filename": direct_filename,
        "filed_date": filed_date,
    }


# ---------------------------------------------------------------------------
# 4. Fetch primary document
# ---------------------------------------------------------------------------

def _strip_html(raw):
    text = re.sub(r"<[^>]+>", " ", raw)
    text = html_lib.unescape(text)
    text = re.sub(r"\s+", " ", text)
    text = re.sub(r"\s+,", ",", text)   # "April 1 , 2026" → "April 1, 2026"
    text = re.sub(r",\s{2,}", ", ", text)  # normalise post-comma spacing
    return text


def _parse_date(raw_str):
    """Parse a date string that may have irregular spacing around the comma."""
    s = raw_str.strip()
    s = re.sub(r"\s*,\s*", ", ", s)   # normalise comma spacing
    s = re.sub(r"\s+", " ", s)
    try:
        return datetime.strptime(s, "%B %d, %Y").date()
    except ValueError:
        return None


def _valid_price(p):
    return 0.10 < p < 10_000


def extract_offer_details(html):
    text = _strip_html(html)
    price_lower = price_upper = None
    expiry = None

    # Detect NAV-based offers before fixed-price patterns fire on market-price references
    nav_m = _NAV_OFFER_RE.search(text)
    if nav_m:
        for pat in (_EXPIRY, _EXPIRY_PRORATION, _EXPIRY_DEF, _EXPIRY_FALLBACK):
            em = pat.search(text)
            if em:
                expiry = _parse_date(em.group(1))
                if expiry:
                    break
        return {
            "price_lower": None,
            "price_upper": None,
            "expiry": expiry,
            "is_nav_offer": True,
            "nav_pct": float(nav_m.group(1)) / 100.0,
        }

    m = _RANGE_TO.search(text)
    if m:
        lo, hi = float(m.group(1)), float(m.group(2))
        if _valid_price(lo) and _valid_price(hi):
            price_lower, price_upper = min(lo, hi), max(lo, hi)

    if price_upper is None:
        m = _RANGE_NOT_GT.search(text)
        if m:
            hi, lo = float(m.group(1)), float(m.group(2))
            if _valid_price(lo) and _valid_price(hi):
                price_lower, price_upper = min(lo, hi), max(lo, hi)

    if price_upper is None:
        m = _RANGE_NOT_LT.search(text)
        if m:
            lo, hi = float(m.group(1)), float(m.group(2))
            if _valid_price(lo) and _valid_price(hi):
                price_lower, price_upper = min(lo, hi), max(lo, hi)

    if price_upper is None:
        m = _RANGE_BETWEEN.search(text)
        if m:
            lo, hi = float(m.group(1)), float(m.group(2))
            if _valid_price(lo) and _valid_price(hi):
                price_lower, price_upper = min(lo, hi), max(lo, hi)

    if price_upper is None:
        m = _FIXED.search(text)
        if m:
            p = float(m.group(1))
            if _valid_price(p):
                price_lower = price_upper = p

    for pat in (_EXPIRY, _EXPIRY_PRORATION, _EXPIRY_DEF, _EXPIRY_FALLBACK):
        m = pat.search(text)
        if m:
            expiry = _parse_date(m.group(1))
            if expiry:
                break

    return {"price_lower": price_lower, "price_upper": price_upper, "expiry": expiry}


# ---------------------------------------------------------------------------
# 6. Market data via Yahoo Finance API (no yfinance dependency)
# ---------------------------------------------------------------------------

def _pick_offer_document(filenames):
    """
    Given a list of exhibit filenames for a filing, return the one most likely
    to be the Offer to Purchase — the document with the complete price range and
    expiry language.  Priority:
      1. Filename contains 'a1a', 'a-1-a', 'a_1_a', or 'offer' (Offer to Purchase)
      2. Filename contains 'a1b' (Letter of Transmittal — also has good date language)
      3. First filename in the list (fallback)
    """
    if not filenames:
        return None
    for fn in filenames:
        fn_lower = fn.lower()
        if re.search(r'a[-_]?1[-_]?a|offertopur|offer.to.purchase', fn_lower):
            return fn
    for fn in filenames:
        if re.search(r'a[-_]?1[-_]?b', fn.lower()):
            return fn
    return filenames[0]


