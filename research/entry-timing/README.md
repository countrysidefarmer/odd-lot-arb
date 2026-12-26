# When to enter an odd-lot tender: filing day vs just before expiry

Run 2026-12-23. Sample: 217 issuer tenders with odd-lot priority, 2001-2026, 209 with a confirmed outcome (4 terminated).
Full output: `results.txt` (main test) and `stress.txt` (robustness).

## Finding

**No entry day is proven best.** Buying at the first close after filing earned more than buying the day before expiry
(+3.0% vs +2.2% per trade), but most of the gap is ordinary market drift over about 20 sessions.

| Entry (buy if below top price, 10bp cost) | Trades | Mean | Median | Win | $/99-share trade |
|---|---|---|---|---|---|
| First close after filing | 195 | +3.0% | +3.5% | 85% | $134 |
| 10 sessions before expiry | 176 | +3.2% | +3.0% | 87% | $131 |
| 5 before | 176 | +2.7% | +2.0% | 87% | $112 |
| 3 before | 174 | +2.4% | +1.8% | 84% | $81 |
| 1 before | 167 | +2.2% | +1.5% | 83% | $66 |

- Each row is significantly above zero (p < 0.001). The differences between rows are the weak part.
- Filing vs 1-before, same offers, stocks >= $1: +1.38% (p=0.0008) unhedged; +0.79% (p=0.09) net of IWM; Holm-adjusted p=0.35.
- Closest to significant: 10 and 5 sessions before vs 1 before, +0.96% and +0.74% net of IWM, Holm p=0.09 and 0.11.
- The announcement jump (+5.0% on average, prior close to filing close) is gone before the first close you can buy.
- Waiting does not reduce the share of losing trades (15% at filing, 18% one day before). It shrinks the average loss (-7.2% to -3.9%).
- Price relative to the range matters more: buying below the bottom of the range (or a fixed price) lost 4% of the time at either date.

## Best EV after a cost of cash (`ev.py`, `ev.txt`)

Per offer seen (skips = 0), 203 offers >= $1, cash tied up until 5 calendar days after expiry (assumed). EV % at 0/10/20/30% annual cost:
filing 3.13/2.26/1.40/0.53; 10 before 2.84/2.39/1.94/1.50; 4 before 2.44/2.20/1.95/1.71; 1 before 1.75/1.60/1.44/1.29.
Point estimate: about 10 sessions before expiry up to ~20% cost, 4-5 before above that, filing day only below ~7%.
Buying anywhere below the top price beats waiting for a price below the bottom (2.39% vs 0.97% at 10%), because the strict rule skips three quarters of offers.
The best day was picked after seeing the data and differs by period; 10 vs 5 before is not significant (p=0.15).

## Method

- `collect.py index` / `docs` -> `prices.py` -> `extract.py` -> `overrides.py` -> `analyse.py`, `stress.py`. Run with `/usr/bin/python3 -I`.
  `collect.py docs` needs `SEC_CONTACT` set. Caches are gitignored.
- Entry uses the first close after EDGAR's acceptance time. Expiry is the date known on that day; extensions count only once filed.
- An offer is kept only if Yahoo's unadjusted price matches the share price quoted in the filing (3%).
- Terminated offers are sold at the first close after the news. If the stock ends above the top price, it is sold instead of tendered.
- p-values are clustered by filing month; Holm adjustment covers the 8 entry dates compared with 1-before.
- `overrides.py` lists each correction made after reading a filing.

## Limits

- 649 candidate filings have no live ticker (delisted or never listed), so they have no prices. Survivorship bias, direction unknown.
- Entries are closing prices, not executable quotes. Broker deadlines and settlement can rule out the last 1-2 sessions.
- No tax. 187 of the 217 filings mention 30% US withholding for foreign holders, sometimes on the gross payment.
- Five offers priced over 1.8x the market were dropped as probable other securities; 8 offers lack a confirmed outcome.
- The sample could reliably detect a timing difference of about 1.3% or more; smaller ones may exist.
