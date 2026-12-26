"""Corrections made after reading the filings. 'exts' = [date filed, new expiry]; 'expiry' = actual expiry; 'clear' = confirmed final price."""
import json
F = {
 "0001193125-21-025391": dict(exts=[["2021-02-25","2021-03-10"]], expiry="2021-03-10"),              # SLM
 "0001193125-07-167751": dict(exts=[], expiry="2007-08-29"),                                       # CME
 "0001193125-08-126357": dict(exts=[], expiry="2008-06-27", clear=17.50),                          # SHO
 "0001193125-23-163260": dict(exts=[], expiry="2023-07-07", clear=10.00),                          # DBI, all tendered shares taken at the $10 cap
 "0001104659-23-005597": dict(exts=[], expiry="2023-02-17"),                                       # IDCC
 "0001193125-20-246637": dict(exts=[], expiry="2020-10-14", clear=23.20),                          # AMCX
 "0001047469-18-003373": dict(exts=[], expiry="2018-05-29", clear=103.0),                          # ABBV
 "0001047469-18-006215": dict(exts=[], expiry="2018-10-15"),                                       # BLBD
 "0001193125-19-136950": dict(exts=[], expiry="2019-05-31", clear=39.25),                          # JCI
 "0000950144-07-006473": dict(exts=[["2007-08-09","2007-08-31"]], expiry="2007-08-31"),              # HD
 "0001144204-07-034475": dict(exts=[["2007-08-08","2007-09-07"]], expiry="2007-09-07"),              # HDSN
 "0001104659-20-107535": dict(exts=[["2020-11-02","2020-11-13"]], expiry="2020-11-13"),              # HTH
 "0001193125-04-168002": dict(exts=[["2004-10-27","2004-11-05"],["2004-11-08","2004-11-22"]], expiry="2004-11-22", clear=29.0),  # LTD/BBWI
 "0000950117-06-001102": dict(exts=[], expiry="2006-04-06"),                                       # BCO
 "0001193125-07-067414": dict(exts=[], expiry="2007-04-24"),                                       # CVS
 "0001047469-16-010267": dict(clear=19.75),                                                        # CRAI 2016
 "0001193125-18-120295": dict(clear=105.0),                                                        # HLF 2018: $52.50 after a 2:1 split on 15 May 2018
 "0001193125-19-197208": dict(clear=148.50),                                                       # BFH
 "0001047469-15-005969": dict(clear=21.50),                                                        # NBHC
 "0001193125-07-170590": dict(clear=45.0),                                                         # BANF
 "0000927946-03-000020": dict(drop="odd-lot priority limited to holders before the offer"),            # GABC
 "0000950116-01-501278": dict(drop="odd-lot priority limited to holders before the offer"),            # AKR 2001
 "0001493152-25-028680": dict(unconfirmed=True),                                                   # ANEB: capped odd-lot priority, no results filed
 "0001096906-26-001428": dict(expiry0="2026-10-27", exts=[], expiry="2026-10-27"),                      # UTMD: "Tuesday, October 7" is a typo for the 27th
}
json.dump(F, open("overrides.json", "w"), indent=1)
