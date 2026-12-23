# Odd-lot tender engine

This branch is a work in progress. The engine discovers issuer filings, stores offer records and calculates 99-share scenarios when reviewed terms and a current executable quote are available. Outputs are in `data/opportunities.json`. It does not execute orders or submit tenders.

## Run

Install `requirements.txt`, set `SEC_CONTACT` to a contact email for EDGAR's User-Agent, and run `python scanner.py --inputs private-inputs.json`. The output file is locked during each scan and replaced atomically. A complete scan requires access to EDGAR. The snapshot includes source URLs, evidence, quote history, lifecycle events and changed fields. Existing reviewed terms are invalidated when an amendment is found.

Inputs are keyed by the original accession under `terms`, `quotes`, `events`, and `amendments`. See `test_engine.py` for the terms and quote fields. Event records contain a state, timestamp and evidence. A settled event also contains realised_net_eur. Provide the broker deadline and investor eligibility from verified sources. The estimated payment date is an assumption used for annualisation.

A quote must include a 99-share executable ask, a USD-per-EUR spot rate, timestamps and source URLs. Optional `commission_usd`, `entry_fx_cost_usd` and `exit_fx_cost_usd` override defaults. The default stock commission is IBKR Pro Fixed, subject to its 1% cap, with zero corporate-action fee and zero incremental FX cost. Confirm the account's actual fees. Optional Alpaca SIP credentials `APCA_API_KEY_ID` and `APCA_API_SECRET_KEY` refresh stock quotes. Provide `fx` with `usd_per_eur`, `fx_as_of` and `fx_source_url` in the inputs. The engine does not obtain FX automatically.

The website suppresses quotes older than 60 seconds and FX older than five minutes. A scan failure leaves the prior snapshot in place, so consumers must check its timestamps and data-quality flags.

## Historical replay

Run `python backtest.py` to replay `data/history_inputs.json`. The checked-in evidence is incomplete and annual estimates are unavailable. The two examples use archived closing prices, a one-cent spread, and SEC-confirmed clearing prices. They are illustrative pre-withholding results. The archived legacy sample is preserved for audit and is not a verified backtest.

## Outstanding work

A live EDGAR scan and paid quote integration need end-to-end validation. Filing terms require human verification, including eligibility, amendments, conditions, increments, withholding, and the broker deadline. A representative historical universe, executable entry and failure exit data, and settlement costs are required for a meaningful backtest. Scan scheduling and durable deployment are not configured.
