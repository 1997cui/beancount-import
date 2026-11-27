import os

import pytest

pytest.importorskip('beancount')

from ..source import SourceResults
import beancount_import.source.boa_creditcard as boa_creditcard
from beancount_import.journal_editor import JournalEditor
from beancount.core.amount import Amount
from beancount.core.data import Posting, Transaction
from beancount.core.number import D


def test_boa_creditcard_source_dedup(tmp_path):
    # Use realistic BOA CSV headers (Posted Date, Reference Number, Payee, Address, Amount)
    csv_content = """Posted Date,Reference Number,Payee,Address,Amount
12/13/2025,24801975347580272595791,"TOUS LES JOURS REDMOND REDMOND WA","REDMOND       WA ",-4.25
12/13/2025,24692165347106055830641,"AMAZON MKTPL*BY1WW5N63 Amzn.com/billWA","Amzn.com/bill WA ",-18.74
12/13/2025,24801975347580272595791,"TOUS LES JOURS REDMOND REDMOND WA","REDMOND       WA ",-4.25
"""

    csv_file = tmp_path / 'boa_test.csv'
    csv_file.write_text(csv_content)

    journal_file = tmp_path / 'journal.beancount'
    journal_file.write_text('2025-01-01 open Assets:Checking\n')

    spec = {
        'transaction_csv_filenames': [str(csv_file)],
        'account': 'Liabilities:Credit-Card:BOA:0000'
    }

    editor = JournalEditor(str(journal_file))
    assert editor.errors == []

    source = boa_creditcard.load(spec, log_status=lambda s: None)
    results = SourceResults()
    source.prepare(editor, results)

    assert 'Liabilities:Credit-Card:BOA:0000' in results.accounts
    # Duplicate reference number should have been deduped, expecting 2 unique refs
    assert len(results.pending) == 2

    refs = set()
    for r in results.pending:
        txn = r.entries[0]
        assert len(txn.postings) == 2
        # Transaction-level metadata should not contain reference keys
        assert not txn.meta or txn.meta == {}
        # BOA posting should have metadata with reference
        boa_posting = next(p for p in txn.postings if p.account == 'Liabilities:Credit-Card:BOA:0000')
        assert 'reference' in boa_posting.meta and boa_posting.meta['reference']
        assert boa_posting.meta.get('filename') == str(csv_file)
        assert boa_posting.meta.get('lineno') is not None
        refs.add(boa_posting.meta['reference'])

        # balancing posting should be to FIXME_ACCOUNT
        bal_posting = next(p for p in txn.postings if p.account != 'Liabilities:Credit-Card:BOA:0000')
        assert bal_posting.account == 'Expenses:FIXME'
        # amounts should balance
        assert float(boa_posting.units.number) == -float(bal_posting.units.number)
        # amounts should be quantized to two decimal places
        assert boa_posting.units.number == boa_posting.units.number.quantize(D('0.01'))
        assert bal_posting.units.number == bal_posting.units.number.quantize(D('0.01'))

    assert refs == {'24801975347580272595791', '24692165347106055830641'}


def test_boa_creditcard_source_skips_existing_journal_reference(tmp_path):
    csv_content = """Posted Date,Reference Number,Payee,Address,Amount
01/01/2025,REF-A,"COCOTREECHEF","WA",-18.74
01/02/2025,REF-B,"DOUGH SAVOR","WA",-12.11
"""

    csv_file = tmp_path / 'boa_test2.csv'
    csv_file.write_text(csv_content)

    # Journal already contains an entry with reference REF-A
    journal_file = tmp_path / 'journal2.beancount'
    journal_file.write_text(
        '2025-01-01 open Liabilities:Credit-Card:BOA:0000\n'
        '2025-01-01 open Expenses:FIXME\n'
        '\n'
        '2025-01-01 * "COCOTREECHEF"\n'
        '  Liabilities:Credit-Card:BOA:0000  -18.74 USD\n'
        '    date: 2025-01-01\n'
        '    reference: "REF-A"\n'
        '  Expenses:FIXME 18.74 USD\n'
    )

    spec = {
        'transaction_csv_filenames': [str(csv_file)],
        'account': 'Liabilities:Credit-Card:BOA:0000'
    }

    editor = JournalEditor(str(journal_file))
    assert editor.errors == []

    source = boa_creditcard.load(spec, log_status=lambda s: None)
    results = SourceResults()
    source.prepare(editor, results)

    # Only the REF-B row should be pending
    assert len(results.pending) == 1
    boa_posting = next(p for p in results.pending[0].entries[0].postings if p.account == 'Liabilities:Credit-Card:BOA:0000')
    assert boa_posting.meta['reference'] == 'REF-B'
    # amount should be quantized to two decimals
    assert boa_posting.units.number == boa_posting.units.number.quantize(D('0.01'))


def test_boa_creditcard_source_clears_only_imported_postings():
    source = boa_creditcard.load(
        {'transaction_csv_filenames': [], 'account': 'Liabilities:Credit-Card:BOA:0000'},
        log_status=lambda s: None)
    units = Amount(D('-18.74'), 'USD')

    def posting(meta):
        return Posting('Liabilities:Credit-Card:BOA:0000', units, None, None, None, meta)

    assert source.is_posting_cleared(posting({'date': None, 'reference': 'REF-A', 'source_desc': 'X'}))
    assert not source.is_posting_cleared(posting({'filename': 'journal.beancount', 'lineno': 1}))
    assert not source.is_posting_cleared(posting(None))


@pytest.mark.parametrize('text, expected', [
    # Store number and repeated city are dropped; the state is split off.
    ('THE HOME DEPOT #4723 REDMOND WA', ('the home depot redmond', 'wa')),
    ('YGF MALATANG BELLEVUE BELLEVUE WA', ('ygf malatang bellevue', 'wa')),
    # Payment-processor prefixes precede the merchant name.
    ('TST*YAN TEA Seattle WA', ('yan tea seattle', 'wa')),
    ('SQ *SOMISOMI Bellevue WA', ('somisomi bellevue', 'wa')),
    # Per-transaction order ids and phone numbers are dropped.
    ('AMAZON MKTPL*BY1WW5N63 Amzn.com/billWA', ('amazon mktpl amzn.com billwa', '')),
    ('PARK STEVENS PASS HONK 303-2963870 CO', ('park stevens pass honk', 'co')),
    # Payees of OFX-era journal entries.
    ('STMTTRN - COCOTREECHEF 131-27305592 WA', ('cocotreechef', 'wa')),
    ('STMTTRN - SQ *WASHINGTON ASBESTO Kirkland - 24692165038101836129680; 08999; ;',
     ('washington asbesto kirkland', '')),
])
def test_split_description(text, expected):
    assert boa_creditcard.split_description(text) == expected


def test_example_features_prefer_source_desc_and_fall_back_to_payee():
    source = boa_creditcard.load(
        {'transaction_csv_filenames': [], 'account': 'Liabilities:Credit-Card:BOA:0000'},
        log_status=lambda s: None)
    posting = Posting('Liabilities:Credit-Card:BOA:0000', Amount(D('-16.54'), 'USD'), None, None, None,
                      {'source_desc': 'THE HOME DEPOT #4723 REDMOND WA', 'reference': 'R'})
    txn = Transaction({}, None, '*', 'Home Depot', 'paint', frozenset(), frozenset(), [posting])
    assert source.get_example_key_value_pairs(txn, posting) == {
        'merchant': 'the home depot redmond', 'state': 'wa'}
    txn = txn._replace(payee='STMTTRN - COCOTREECHEF 131-27305592 WA')
    assert source.get_example_key_value_pairs(txn, posting._replace(meta={})) == {
        'merchant': 'cocotreechef', 'state': 'wa'}
