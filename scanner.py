"""Build Kenny's read-only snapshot. Persist each complete scan by atomic rename."""
import argparse
import fcntl
import json
import os
import tempfile
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo
import requests
from pathlib import Path
import re

from edgar import (parse_hit, search_edgar, _make_session, _pick_offer_document,
                   _sec_get, _strip_html, extract_offer_details)


def instant(value):
    value = re.sub(r"(\.\d{6})\d+", r"\1", value)
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError("timestamp must include UTC offset")
    return dt


def number(value):
    d = Decimal(str(value))
    if not d.is_finite() or d < 0:
        raise ValueError("expected a finite nonnegative amount")
    return d


def usd(value):
    return float(round(value, 2))


def atomic(path, data):
    with tempfile.NamedTemporaryFile(dir=path.parent, mode="w", delete=False) as f:
        json.dump(data, f, indent=2, sort_keys=True, allow_nan=False)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, path)


def filings(hits, known):
    session = _make_session()
    grouped = {}
    for hit in hits:
        meta = parse_hit(hit)
        form = hit["_source"].get("form")
        if not meta or form not in {"SC TO-I", "SC TO-I/A"}:
            continue
        acc = meta["adsh"]
        if acc in known and known[acc].get("document_checked"):
            continue
        m, names = grouped.setdefault(acc, (dict(meta, form=form), set()))
        if meta["direct_filename"]:
            names.add(meta["direct_filename"])
    for acc, (m, names) in sorted(grouped.items()):
        name = _pick_offer_document(sorted(names))
        url = m["filing_link"] + (name or "")
        row = dict(accession=acc, form=m["form"], cik=m["cik"], ticker=m["ticker"],
                   filed=str(m["filed_date"]), source_url=url, document_checked=False)
        if name:
            try:
                html = _sec_get(session, url).text
                terms = extract_offer_details(html)
                body = _strip_html(html)
                row.update(document_checked=True, extracted={
                    k: str(v) for k, v in terms.items() if v is not None},
                    passages=[body[max(0, x.start()-120):x.end()+320] for pattern in
                              [r'odd.lot holder', r'in the aggregate', r'increments of',
                               r'conditions of the offer', r'withhold.{0,60}gross']
                              for x in [re.search(pattern, body, re.I)] if x])
                match = re.search(r'originally filed.{0,240}?on\s+([A-Z][a-z]+ \d{1,2}, \d{4})', body, re.I)
                if match:
                    row["original_date"] = datetime.strptime(match[1], "%B %d, %Y").date().isoformat()
            except (ValueError, OSError, requests.RequestException) as e:
                row["document_error"] = type(e).__name__
        known[acc] = row


def scenario(price, quote, terms, now):
    ask, fx = number(quote["ask_usd"]), number(quote["usd_per_eur"])
    gross = price * 99
    cost = ask * 99
    commission = number(quote.get("commission_usd", min(Decimal(1), cost / 100)))
    cash = cost + commission + number(quote.get("entry_fx_cost_usd", 0))
    withheld = gross * number(terms["gross_withholding_rate"])
    net = gross - cash - number(quote.get("exit_fx_cost_usd", 0))
    days = (instant(terms["estimated_payment_at"]) - now).total_seconds() / 86400
    eur = (net - withheld) / fx
    return dict(price_usd=float(price), cash_usd=usd(cash), cash_eur=usd(cash / fx),
                commission_usd=usd(commission), processing_fee_usd=0,
                before_withholding_eur=usd(net / fx), withheld_eur=usd(withheld / fx),
                net_eur=usd(eur), annualised_pct=round(float(eur * fx / cash)*36500/days, 2),
                meets_hurdle=eur > 30)


def evaluate(row, terms, q, now):
    flags = row["data_quality_flags"]
    if not terms or sorted(terms.get("accessions", [])) != sorted(row["filings"]):
        flags.append("review_current_filings")
        return
    row["terms"] = terms
    try:
        if not (terms["priority"] is True and terms["tender_all"] is True
                and terms["aggregate_limit_exclusive"] == 100 and terms["existing_shares"] == 0
                and terms["conditions"] and terms["eligible"] is True and terms["source_url"]
                and terms["broker_deadline_source"] and terms["withholding_source"]):
            flags.append("eligibility_unconfirmed")
        lo, hi = map(number, (terms["floor"], terms["ceiling"]))
        if not 0 < lo <= hi or (hi > lo and (not number(terms["increment"]) or
                                               (hi-lo) % number(terms["increment"]))):
            flags.append("invalid_range")
        deadline = min(instant(terms["expiry"]), instant(terms["broker_deadline"]))
        if now >= deadline or instant(terms["estimated_payment_at"]) < instant(terms["expiry"]):
            flags.append("deadline_or_payment_date")
        if number(terms["gross_withholding_rate"]) > 1:
            flags.append("invalid_withholding")
        if not q:
            flags.append("missing_ask")
            return
        stamp = instant(q["as_of"])
        local = stamp.astimezone(ZoneInfo("America/New_York"))
        if local.weekday() >= 5 or not 570 <= 60*local.hour+local.minute < 960:
            flags.append("outside_regular_hours")
        if not (0 <= (now-stamp).total_seconds() <= 60 and q["executable"] is True
                and q["size_shares"] >= 99 and q["source_url"] and number(q["ask_usd"]) > 0
                and number(q["usd_per_eur"]) > 0 and q["fx_source_url"] and
                0 <= (now-instant(q["fx_as_of"])).total_seconds() <= 300):
            flags.append("quote_or_fx_unusable")
        if flags:
            return
        row["scenarios"] = {k: scenario(p, q, terms, now) for k,p in
                            (("conservative", lo), ("potential", hi))}
        low, high = row["scenarios"].values()
        row["classification"] = ("conservative" if low["meets_hurdle"] else
                                 "potential_only" if high["meets_hurdle"] else "below_hurdle")
    except (KeyError, TypeError, ArithmeticError, ValueError):
        flags.append("incomplete_or_invalid_inputs")


def build(old, known, inputs, now):
    roots = {k:[k] for k,v in known.items() if v["form"] == "SC TO-I"}
    unresolved = []
    links = dict(old.get("amendment_links", {}), **inputs.get("amendments", {}))
    for k, v in known.items():
        if k in roots:
            continue
        candidates = [r for r in roots if known[r]["cik"] == v["cik"]]
        parent = links.get(k)
        matches = [r for r in candidates if known[r]["filed"] == v.get("original_date")]
        if parent not in candidates:
            parent = matches[0] if len(matches) == 1 else None
        if parent:
            roots[parent].append(k)
        else:
            unresolved.append(k)
    offers = {}
    for root, ids in roots.items():
        prior = old.get("offers", {}).get(root, {})
        history = list(prior.get("quotes", []))
        q = inputs.get("quotes", {}).get(root, history[-1] if history else None)
        if q and q not in history:
            history.append(q)
        row = dict(ticker=known[root]["ticker"], filings=sorted(ids), quotes=history,
                   lifecycle="discovered", classification=None, scenarios=None, terms=None,
                   events=prior.get("events", [])[:], data_quality_flags=[])
        if any(known[k]["cik"] == known[root]["cik"] for k in unresolved):
            row["data_quality_flags"].append("unresolved_amendment")
        if any(not known[k].get("document_checked") for k in ids):
            row["data_quality_flags"].append("filing_document_unavailable")
        review = inputs.get("terms", {}).get(root, prior.get("review"))
        row["review"] = review
        evaluate(row, review, q, now)
        if row["classification"] in {"conservative","potential_only"}:
            row["lifecycle"] = "qualified"
        events = row["events"]
        for event in inputs.get("events", {}).get(root, []):
            if event in events:
                continue
            previous = events[-1]["state"] if events else row["lifecycle"]
            allowed = {"discovered":{"purchased","withdrawn"}, "qualified":{"purchased","withdrawn"},
                       "purchased":{"tendered","withdrawn"}, "tendered":{"settled","withdrawn"}}
            if (event["state"] not in allowed.get(previous, set()) or not event["evidence"]
                or instant(event["at"]) > now or (events and instant(event["at"]) < instant(events[-1]["at"]))
                or (event["state"] == "settled" and "realised_net_eur" not in event)):
                raise ValueError("invalid evidenced lifecycle transition for " + root)
            events.append(event)
        if events:
            row.update(lifecycle=events[-1]["state"], classification=None)
        offers[root] = row
    changes = {k:[f for f in row if prior.get(f) != row[f]] for k,row in offers.items()
               for prior in [old.get("offers", {}).get(k,{})] if prior != row}
    return dict(schema_version=2, scanned_at=now.isoformat(), filings=known, offers=offers,
                amendment_links=links, unresolved_amendments=sorted(unresolved), changes=changes)


def refresh_quotes(inputs, known, old):
    if not os.environ.get("APCA_API_KEY_ID"):
        return
    headers = {"APCA-API-KEY-ID": os.environ["APCA_API_KEY_ID"],
               "APCA-API-SECRET-KEY": os.environ["APCA_API_SECRET_KEY"]}
    for root, filing in known.items():
        review = inputs.get("terms", {}).get(root) or old.get("offers", {}).get(root, {}).get("review")
        if not review or not filing["ticker"] or instant(review["expiry"]) <= datetime.now(timezone.utc):
            continue
        url = "https://data.alpaca.markets/v2/stocks/{}/quotes/latest".format(filing["ticker"])
        response = requests.get(url, params={"feed":"sip"}, headers=headers, timeout=15)
        response.raise_for_status()
        data = response.json()["quote"]
        quote = dict(inputs.get("fx", {}), ask_usd=data["ap"], size_shares=data["as"],
                     as_of=data["t"], source_url=response.url,
                     executable=data["c"] == ["R"] and data["z"] in {"A","B","C"}
                     and 0 < data["bp"] <= data["ap"])
        inputs.setdefault("quotes", {})[root] = quote


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--inputs", type=Path)
    parser.add_argument("--output", type=Path, default=Path("data/opportunities.json"))
    args = parser.parse_args()
    with Path(str(args.output)+".lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        old = json.loads(args.output.read_text()) if args.output.exists() else {}
        today = datetime.now(timezone.utc).date()
        start = date.fromisoformat(old["scanned_at"][:10])-timedelta(days=2) if old.get("scanned_at") else today-timedelta(days=180)
        known = deepcopy(old.get("filings", {}))
        while start <= today:
            end = min(today, start+timedelta(days=6))
            filings(search_edgar(start.isoformat(), end.isoformat()), known)
            start = end+timedelta(days=1)
        inputs = json.loads(args.inputs.read_text()) if args.inputs else {}
        refresh_quotes(inputs, known, old)
        atomic(args.output, build(old, known, inputs, datetime.now(timezone.utc)))


if __name__ == "__main__":
    main()
