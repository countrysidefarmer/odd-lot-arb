import unittest
from datetime import datetime, timezone, timedelta
from copy import deepcopy
from scanner import build

NOW = datetime(2026, 12, 22, 16, tzinfo=timezone.utc)
ROOT = 'original'
KNOWN = {ROOT: dict(form='SC TO-I', cik='1', ticker='XYZ', filed='2026-12-01', document_checked=True)}
TERMS = dict(accessions=[ROOT], priority=True, tender_all=True, aggregate_limit_exclusive=100,
             existing_shares=0, conditions='subject to financing', eligible=True,
             source_url='https://example.org/offer', broker_deadline_source='broker',
             withholding_source='filing', floor=10, ceiling=11, increment=.05,
             expiry='2026-12-30T17:00:00-05:00', broker_deadline='2026-12-29T17:00:00-05:00',
             estimated_payment_at='2027-01-04T17:00:00-05:00', gross_withholding_rate=0)
QUOTE = dict(ask_usd=10, usd_per_eur=1, as_of=NOW.isoformat(), fx_as_of=NOW.isoformat(),
             source_url='quote', fx_source_url='fx', executable=True, size_shares=100)

class EngineTest(unittest.TestCase):
    def test_potential_and_withholding(self):
        inputs = dict(terms={ROOT:TERMS}, quotes={ROOT:QUOTE})
        row = build({}, KNOWN, inputs, NOW)['offers'][ROOT]
        self.assertEqual(row['classification'], 'potential_only')
        self.assertEqual(row['scenarios']['conservative']['net_eur'], -1)
        self.assertEqual(row['scenarios']['potential']['net_eur'], 98)
        inputs = deepcopy(inputs)
        inputs['terms'][ROOT]['gross_withholding_rate'] = .3
        row = build({}, KNOWN, inputs, NOW)['offers'][ROOT]
        self.assertEqual(row['classification'], 'below_hurdle')
        self.assertEqual(row['scenarios']['potential']['withheld_eur'], 326.7)

    def test_amendment_invalidates_review(self):
        known = deepcopy(KNOWN)
        known['amendment'] = dict(form='SC TO-I/A', cik='1', original_date='2026-12-01', document_checked=True)
        row = build({}, known, dict(terms={ROOT:TERMS}, quotes={ROOT:QUOTE}), NOW)['offers'][ROOT]
        self.assertIn('review_current_filings', row['data_quality_flags'])
        self.assertIsNone(row['classification'])

    def test_stale_quote_and_evidence(self):
        q = dict(QUOTE, as_of=(NOW-timedelta(minutes=2)).isoformat())
        result = build({}, KNOWN, dict(terms={ROOT:TERMS}, quotes={ROOT:q}), NOW)
        self.assertIn('quote_or_fx_unusable', result['offers'][ROOT]['data_quality_flags'])
        with self.assertRaises(ValueError):
            build({}, KNOWN, dict(events={ROOT:[dict(state='settled', evidence='x', at=NOW.isoformat())]}), NOW)

if __name__ == '__main__':
    unittest.main()
