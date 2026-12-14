"""Freeze an invoice calculation for approval without retaining API credentials."""

from __future__ import annotations

import datetime as dt
import gzip
import json
from dataclasses import asdict, fields
from pathlib import Path

import pandas as pd

from nemo_app.billing.gold_audit import GoldAuditReport, GoldAuditRow
from nemo_app.billing.invoice_model import InvoiceDocument, ProjectSummary
from nemo_app.reports.yearly_revenue import cents

from .service import InvoiceCalculation


def save_preview(path: Path, calculation: InvoiceCalculation) -> None:
    documents = []
    for doc in calculation.documents:
        item = {
            f.name: getattr(doc, f.name) for f in fields(doc) if f.name not in {"lines", "projects"}
        }
        item["projects"] = [asdict(project) for project in doc.projects]
        frame = doc.lines.astype(object)
        item["lines"] = frame.where(frame.notna(), None).to_dict("split")
        documents.append(item)
    with gzip.open(path, "wt", encoding="utf-8") as stream:
        json.dump(
            dict(
                documents=documents,
                audit=asdict(calculation.gold_audit),
                count=calculation.row_count,
                stages=calculation.stages,
                statuses=calculation.po_statuses,
            ),
            stream,
            default=lambda value: value.isoformat() if isinstance(value, dt.date) else str(value),
            allow_nan=False,
        )


def load_preview(path: Path) -> InvoiceCalculation:
    with gzip.open(path, "rt", encoding="utf-8") as stream:
        data = json.load(stream)
    documents = []
    for item in data["documents"]:
        frame = pd.DataFrame(**item["lines"])
        for column in ("Start_dt", "End_dt"):
            frame[column] = frame[column].map(
                lambda value: dt.datetime.fromisoformat(value) if value else None
            )
        item["lines"] = frame
        item["generated_at"] = dt.datetime.fromisoformat(item["generated_at"])
        item["projects"] = tuple(ProjectSummary(**row) for row in item["projects"])
        if item["access_fee_project"]:
            item["access_fee_project"] = tuple(item["access_fee_project"])
        documents.append(InvoiceDocument(**item))
    audit = data["audit"]
    for row in audit["rows"]:
        for column in ("usage_start", "usage_end", "closest_log_time"):
            if row[column]:
                row[column] = dt.datetime.fromisoformat(row[column])
    audit["rows"] = tuple(GoldAuditRow(**row) for row in audit["rows"])
    return InvoiceCalculation(
        tuple(documents),
        GoldAuditReport(**audit),
        data["count"],
        data["stages"],
        tuple(data["statuses"]),
    )


def invoice_review(calculation: InvoiceCalculation, snapshot, hourly_caps: bool) -> dict:
    stages = []
    last = None
    for label, amount in calculation.stages.items():
        value = cents(amount)
        stages.append(
            dict(
                label=label,
                total=value / 100,
                change=None if last is None else (value - last) / 100,
            )
        )
        last = value
    rows = []
    previous = {}
    gold = 0
    for i, doc in enumerate(calculation.documents):
        prior = (dt.date.fromisoformat(doc.period + "-01") - dt.timedelta(days=1)).strftime("%Y-%m")
        if prior not in previous:
            report = snapshot(prior, hourly_caps=hourly_caps)
            previous[prior] = (report or {}).get("pis", [])
        candidates = [
            p
            for p in previous[prior]
            if doc.pi_email and (p.get("email") or "").casefold() == doc.pi_email.casefold()
        ]
        base = cents(candidates[0]["total"]) if len(candidates) == 1 else None
        value = cents(doc.invoice_total)
        change = round((value - base) * 100 / base, 1) if base is not None and base > 0 else None
        status = calculation.po_statuses[i] if calculation.po_statuses else "Lookup off"
        gold += cents((doc.gold_deposition_subtotal or (0, 0))[1])
        rows.append(
            dict(
                period=doc.period,
                pi=doc.pi_name,
                number=doc.invoice_number,
                total=value / 100,
                prior=base / 100 if base is not None else None,
                change=change,
                flag=base is not None and base > 0 and abs(value - base) * 4 >= base,
                po=doc.purchase_order,
                status=status,
                exception=status not in {"Lookup off", "Not eligible", "Matched"},
            )
        )
    return dict(
        stages=stages,
        rows=rows,
        total=sum(cents(row["total"]) for row in rows) / 100,
        gold=gold / 100,
        exceptions=sum(row["exception"] for row in rows),
        gold_status=calculation.gold_audit.source_status,
        gold_exceptions=calculation.gold_audit.exception_count,
    )
