from __future__ import annotations

import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from nemo_app.invoices.excel_parser import parse_invoice_workbook
from nemo_app.invoices.excel_renderer import render_invoice_workbook
from nemo_app.invoices.pdf_renderer import _invoice_detail_lines, render_invoice_pdf
from nemo_app.invoices.purchase_orders import match_purchase_orders
from tests.test_invoice_characterization import InvoiceCharacterizationTests as Fixtures

HEADER = ["Institution Name", "PI Name", "PO No. ", "Valid (Yes/No)", "Starts", "Ends"]


class PurchaseOrderTests(unittest.TestCase):
    def setUp(self):
        document = Fixtures().document("External Academic")
        self.invoice = replace(document, projects=document.projects[:1])

    def test_unique_match_and_invoice_formats(self):
        rows = [HEADER, ["Example University", "Ada PI", "000123", "Yes"]]
        numbers, skipped = match_purchase_orders(rows, [self.invoice])
        self.assertEqual((numbers, skipped), (["000123"], 0))
        document = replace(self.invoice, purchase_order=numbers[0])
        self.assertIn("PO Number: 000123", _invoice_detail_lines(document))
        self.assertEqual(document.invoice_total, self.invoice.invoice_total)
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)
            workbook = render_invoice_workbook(document, path / "invoice.xlsx")
            self.assertEqual(parse_invoice_workbook(workbook).purchase_order, "000123")
            self.assertTrue(render_invoice_pdf(document, path / "invoice.pdf").is_file())

    def test_conflicting_and_partial_period_matches_are_skipped(self):
        first = ["Example University", "PI, Ada", "PO-1", "Yes"]
        second = ["Other University", "PI, Ada", "PO-2", "Yes"]
        self.assertEqual(match_purchase_orders([HEADER, first, second], [self.invoice]), ([""], 1))
        self.assertEqual(
            match_purchase_orders([HEADER, [*first, "4/15/2026"]], [self.invoice]), ([""], 1)
        )

    def test_inactive_non_external_and_non_matching_rows_are_ignored(self):
        local = Fixtures().document()
        for row in (
            ["Example University", "PI, Ada", "PO-1", "No"],
            ["Example University", "Other PI", "PO-1", "Yes"],
            ["Example University", "PI, Ada", "PO-1", "Yes", "", "3/31/2026"],
        ):
            self.assertEqual(match_purchase_orders([HEADER, row], [self.invoice]), ([""], 0))
        row = ["Example University", "PI, Ada", "PO-1", "Yes"]
        self.assertEqual(match_purchase_orders([HEADER, row], [local]), ([""], 0))
