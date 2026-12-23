"""Replay dated tender decisions and separately report illustrative close-price proxies."""
import argparse
import json
from datetime import date
from pathlib import Path
from statistics import mean

from scanner import atomic, evaluate, instant, number, usd


def replay(dataset):
    trades, excluded = [], []
    seen = set()
    for case in dataset["cases"]:
        key = case["offer_id"]
        if key in seen:
            raise ValueError("duplicate historical offer: " + key)
        seen.add(key)
        now = instant(case["decision_at"])
        row = dict(filings=case["accessions"], data_quality_flags=[])
        evaluate(row, case["terms"], case["quote"], now)
        if not row.get("classification") in {"conservative", "potential_only"}:
            excluded.append(dict(id=key, reason=row["data_quality_flags"] or ["below_hurdle"]))
            continue
        outcome = case.get("outcome", {})
        failed = outcome.get("status") == "withdrawn"
        field = "liquidation_bid_usd" if failed else "actual_clear_usd"
        if (outcome.get("status") not in {"withdrawn","settled"} or not outcome.get("source_url")
                or field not in outcome or not outcome.get("cash_available_at")):
            excluded.append(dict(id=key, reason=["unresolved_exit"]))
            continue
        q = case["quote"]
        cost = number(q["ask_usd"]) * 99
        commission = number(q.get("commission_usd", min(1,cost/100)))
        cash = cost + commission + number(q.get("entry_fx_cost_usd", 0))
        proceeds = number(outcome[field]) * 99
        charges = number(outcome["exit_fees_usd"]) + number(outcome["withheld_usd"])
        net = (proceeds-charges)/number(outcome["usd_per_eur"]) - cash/number(q["usd_per_eur"])
        days = (instant(outcome["cash_available_at"])-now).total_seconds()/86400
        if days <= 0 or not date.fromisoformat(dataset["start"]) <= now.date() <= date.fromisoformat(dataset["end"]):
            raise ValueError("historical dates inconsistent")
        trades.append(dict(id=key, failed=failed, net_eur=usd(net), days=days,
                           classification=row["classification"], source_url=outcome["source_url"]))
    years = ((date.fromisoformat(dataset["end"])-date.fromisoformat(dataset["start"])).days+1)/365.25
    complete = dataset["complete_universe"] and all(e["reason"] == ["below_hurdle"] for e in excluded)
    profits = [t["net_eur"] for t in trades]
    return dict(trades=trades, excluded=excluded, complete=complete,
                expected_net_eur=mean(profits) if profits else None,
                worst_net_eur=min(profits, default=None),
                average_days=mean(t["days"] for t in trades) if trades else None,
                opportunities_per_year=len(trades)/years if complete else None,
                earnings_per_year_eur=sum(profits)/years if complete else None)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", type=Path, default=Path("data/history_inputs.json"))
    parser.add_argument("--output", type=Path, default=Path("data/historical.json"))
    args = parser.parse_args()
    data = json.loads(args.input.read_text())
    report = replay(data)
    # Sensitivity only. Historical close plus one cent, one fixed-plan buy,
    # spot FX, before investor-specific withholding. Never extrapolate this sample.
    proxies = []
    for case in data.get("close_proxies", []):
        entry = number(case["close"]) * number(case["split_factor"]) + number("0.01")
        pnl = 99 * (number(case["actual_clear"]) - entry) - 1
        proxies.append(dict(case, model_entry_usd=float(entry), pre_withholding_net_usd=usd(pnl)))
    report.update(close_proxies=proxies, coverage_notes=data["coverage_notes"])
    atomic(args.output, report)


if __name__ == "__main__":
    main()
