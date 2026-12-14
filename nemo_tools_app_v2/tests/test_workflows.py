import datetime as dt
import os
import tempfile
import unittest
import zipfile
from dataclasses import replace
from io import BytesIO
from pathlib import Path
from unittest.mock import patch

from nemo_app.config import AppConfig
from nemo_app.invoices.excel_parser import parse_invoice_workbook
from nemo_app.invoices.purchase_orders import match_purchase_orders
from nemo_app.invoices.review import invoice_review
from nemo_app.invoices.service import InvoiceOptions, calculate_invoices
from nemo_app.jobs.cleanup import cleanup
from nemo_app.jobs.handlers import run_job
from nemo_app.jobs.store import JobStore, LostClaim, SecretCipher
from nemo_app.reports.yearly_revenue import add_comparisons, yearly_revenue
from nemo_app.web.app import create_app
from tests import test_invoice_characterization as invoices
from tests.test_purchase_orders import HEADER
from tests.test_revenue import RevenueGoldLog, RevenueMetadata, revenue_source
from tests.test_yearly_revenue import saved


class WorkflowTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        root = Path(folder.name)
        self.config = replace(
            AppConfig.from_env(base_dir=root),
            environment="development",
            access_password="",
            data_dir=root / "data",
            asset_dir=root,
            job_secret_key="",
            read_only_api_token="sample",
            angstrom_log_app_url="https://example.invalid",
        )
        self.app = create_app(self.config)
        self.app.testing = True
        self.client = self.app.test_client()
        self.store = self.app.extensions["job_store"]

    def stale(self):
        with self.store._connection() as conn:
            conn.execute("UPDATE jobs SET heartbeat_at=''")
        self.store.recover_stale_jobs(60)

    def test_ownership_and_interrupted_writes(self):
        key = self.store.enqueue("invoice", payload={})
        original = self.store.claim_next("same")
        self.stale()
        next_job = self.store.claim_next("same")
        self.assertNotEqual(next_job.worker_id, original.worker_id)
        with self.assertRaises(LostClaim):
            self.store.complete(key, worker_id=original.worker_id, summary="stale", result={})
        with self.assertRaises(LostClaim):
            self.store.fail(key, worker_id=original.worker_id, error="stale")
        with self.assertRaises(LostClaim):
            self.store.progress(key, 1, 2, "stale", worker_id=original.worker_id)
        self.store.heartbeat(next_job)
        self.assertTrue(self.store.health()["online"])
        self.assertEqual(self.store.recover_stale_jobs(60), 0)
        live = self.store.enqueue("user_import", payload={"dry_run": False})
        self.store.claim_next("other")
        self.stale()
        self.assertEqual(self.store.get(live).status, "failed")

    def test_bad_key_does_not_block_next_job(self):
        bad = self.store.enqueue("invoice", payload={}, secrets={"api_token": "x"})
        good = self.store.enqueue("report", payload={})
        changed = JobStore(self.store.path, cipher=SecretCipher())
        self.assertEqual(changed.claim_next("worker").id, good)
        self.assertEqual(changed.get(bad).status, "failed")
        self.assertIn("credentials", changed.get(bad).error)

    def test_upgrade_scrubs_legacy_expired_jobs_and_preserves_pending(self):
        old = self.store.enqueue("newsletter_add", payload={"contacts": ["test"]})
        pending = self.store.enqueue("report", payload={"month": "2026-03"})
        with self.store._connection() as conn:
            conn.execute("UPDATE jobs SET status='expired' WHERE id=?", (old,))
            conn.execute("DROP INDEX jobs_owner")
            conn.execute("ALTER TABLE jobs DROP COLUMN owner")
            conn.execute("DROP TABLE cleanup_queue")
            conn.execute("DROP TABLE worker_status")
        reopened = JobStore(self.store.path, cipher=self.store.cipher)
        self.assertFalse(reopened.get(old).payload)
        self.assertEqual(reopened.logs(old), [])
        self.assertEqual(reopened.health()["retries"], 1)
        self.assertEqual(reopened.get(pending).payload, {"month": "2026-03"})
        self.assertEqual(reopened.claim_next("worker").id, pending)

    def test_cleanup_retries_and_scrubs(self):
        key = self.store.enqueue("newsletter_add", payload={"contacts": ["example"]})
        job = self.store.claim_next("worker")
        self.store.fail(key, worker_id=job.worker_id, error="private message")
        path = self.config.jobs_dir / key
        path.mkdir()
        with self.store._connection() as conn:
            conn.execute("UPDATE jobs SET finished_at='2001'")
        with (
            patch("nemo_app.jobs.cleanup.shutil.rmtree", side_effect=PermissionError),
            self.assertLogs(level="ERROR"),
        ):
            self.assertEqual(cleanup(self.config, store=self.store), 0)
        self.assertEqual(self.store.logs(key), [])
        self.assertFalse(self.store.get(key).payload)
        self.assertFalse(self.store.get(key).error)
        self.assertEqual(cleanup(self.config, store=self.store), 1)
        self.assertFalse(path.exists())
        self.assertEqual(self.store.health()["retries"], 0)

    def test_preview_generation_and_session_history(self):
        self.client.get("/tools/invoices")
        with self.client.session_transaction() as session:
            csrf = session["csrf_token"]
        response = self.client.post(
            "/tools/invoices",
            data=dict(
                csrf_token=csrf,
                source="api",
                billing_month="2026-04",
                action="preview",
                make_zip="on",
                generate_pdf="on",
                generate_excel="on",
            ),
        )
        self.assertEqual(response.status_code, 302)
        url = response.location
        self.assertIn(url, self.client.get("/jobs").text)
        self.assertNotIn(url, self.app.test_client().get("/jobs").text)
        job = self.store.claim_next("worker")
        with (
            patch.dict(os.environ, {"NEMO_PO_SPREADSHEET_ID": ""}),
            patch("nemo_app.jobs.handlers.fetch_billing_dataframe", return_value=revenue_source()),
            patch("nemo_app.jobs.handlers.JobContext.metadata", return_value=RevenueMetadata()),
            patch("nemo_app.jobs.handlers.AngstromLogClient", return_value=RevenueGoldLog()),
        ):
            run_job(self.config, self.store, job)
        preview = self.store.get(job.id).result
        review = preview["data"]["review"]
        self.assertEqual(preview["files"], [])
        self.assertGreater(review["gold"], 0)
        self.assertEqual(review["stages"][-1]["total"], review["total"])
        self.assertIn("Generate reviewed invoices", self.client.get(url).text)
        self.assertFalse(self.store.approve_preview(job.id, "other"))
        self.assertEqual(
            self.client.post(url + "/generate", data={"csrf_token": csrf}).status_code, 302
        )
        self.assertEqual(
            self.client.post(url + "/generate", data={"csrf_token": csrf}).status_code, 409
        )
        approved = self.store.claim_next("worker")
        with (
            patch("nemo_app.jobs.handlers._calculate_invoice", side_effect=AssertionError),
            patch.object(self.store, "progress", wraps=self.store.progress) as progress,
        ):
            run_job(self.config, self.store, approved)
        self.assertTrue(all(c.args[1] < c.args[2] for c in progress.call_args_list))
        self.assertIn("Packaging", progress.call_args_list[-1].args[3])
        self.assertNotIn("Generate reviewed invoices", self.client.get(url).text)
        with (
            self.client.get(url + "/files/0") as download,
            zipfile.ZipFile(BytesIO(download.data)) as archive,
        ):
            name = next(
                name
                for name in archive.namelist()
                if name.endswith(".xlsx") and not name.startswith("CNI-Nemo-")
            )
            path = self.config.data_dir / "invoice.xlsx"
            path.write_bytes(archive.read(name))
            doc = parse_invoice_workbook(path)
            self.assertEqual(doc.invoice_number, review["rows"][0]["number"])
            self.assertEqual(doc.invoice_total, review["rows"][0]["total"])
            self.assertIn(name.replace(".xlsx", ".pdf"), archive.namelist())
        with self.client.get(url + "/files/1") as source:
            self.assertIn("billing_source.csv", source.headers["Content-Disposition"])

    def test_pi_review_uses_unique_prior_month_and_matching_cap_mode(self):
        calculation = calculate_invoices(
            revenue_source(), metadata=RevenueMetadata(), options=InvoiceOptions()
        )
        doc = replace(calculation.documents[0], pi_email="ada@example.edu")
        calculation = replace(calculation, documents=(doc,))
        rows = [{"email": "ADA@example.edu", "total": doc.invoice_total / 2}]

        def snapshot(period, *, hourly_caps):
            self.assertEqual(period, "2026-03")
            self.assertTrue(hourly_caps)
            return {"pis": rows}

        row = invoice_review(calculation, snapshot, True)["rows"][0]
        self.assertTrue(row["flag"])
        self.assertEqual(row["change"], 100)
        rows.append(rows[0])
        self.assertIsNone(invoice_review(calculation, snapshot, True)["rows"][0]["prior"])

    def test_purchase_order_reasons(self):
        doc = invoices.InvoiceCharacterizationTests().document("External Academic")
        doc = replace(doc, projects=doc.projects[:1])
        for end, expected in [
            ("2026-03-31", "Expired"),
            ("2026-04-15", "Partial period"),
            ("bad", "Invalid dates"),
            ("2026-05-01", "Matched"),
        ]:
            statuses = []
            match_purchase_orders(
                [HEADER, ["School", "Ada PI", "A1", "Yes", "", end]], [doc], statuses=statuses
            )
            self.assertEqual(statuses, [expected])

    def test_trends_require_matched_months(self):
        months = {
            "2025-01": saved(total=100),
            "2025-12": saved(total=0),
            "2026-01": saved(total=120),
            "2026-03": saved(total=250),
            "2025-03": saved(total=200),
        }
        today = dt.date(2026, 3, 15)

        def year(value):
            return yearly_revenue(value, today=today, monthly_report=months.get)

        report = year(2026)
        add_comparisons(report, year(2025), today)
        self.assertEqual(report["comparisons"][0]["months"], 1)
        self.assertEqual(report["comparisons"][0]["change"], 20)
        self.assertEqual(report["comparisons"][1]["change"], 0)
        self.assertIsNone(report["months"][0]["monthly_change"])
        self.assertIsNone(report["months"][2]["monthly_change"])
        self.assertEqual(report["months"][2]["annual_change"], 25)
