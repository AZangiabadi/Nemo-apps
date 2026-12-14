from __future__ import annotations

import datetime as dt
import zipfile
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from pathlib import Path

import pandas as pd
import requests
from openpyxl import Workbook

from nemo_app.angstrom.client import AngstromLogClient
from nemo_app.billing.gold import (
    add_gold_deposition_charges,
    angstrom_source_window,
    angstrom_tool_ids,
)
from nemo_app.billing.gold_audit import (
    GoldAuditReport,
    billable_logged_thickness,
    build_gold_audit_report,
    logged_gold_runs,
    reported_gold_usage,
)
from nemo_app.billing.invoice_model import InvoiceDocument
from nemo_app.billing.prepare import exclude_waived_charges, prepare_usage_dataframe
from nemo_app.billing.text import month_label, safe_filename
from nemo_app.invoices.purchase_orders import match_purchase_orders
from nemo_app.nemo.metadata import MetadataRepository, project_pi

from .customization import DEFAULT_INVOICE_CUSTOMIZATION, InvoiceCustomization
from .excel_renderer import render_invoice_workbook
from .excel_styles import CURRENCY_FORMAT, autosize_columns, style_table_header
from .gold_audit_renderer import render_gold_audit_workbook
from .pdf_renderer import render_invoice_pdf

ProgressCallback = Callable[[int, int, str], None]


class NoInvoiceableRows(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class InvoiceOptions:
    generate_excel: bool = True
    generate_pdf: bool = True
    make_zip: bool = True
    use_cache: bool = True
    apply_hourly_caps: bool = True


@dataclass(frozen=True, slots=True)
class InvoiceResult:
    files: tuple[Path, ...]
    invoice_count: int
    excel_count: int
    pdf_count: int
    row_count: int
    gold_audit_rows: int
    gold_audit_exceptions: int


@dataclass(frozen=True)
class InvoiceCalculation:
    documents: tuple[InvoiceDocument, ...]
    gold_audit: GoldAuditReport
    row_count: int
    stages: dict[str, float] = field(default_factory=dict)
    po_statuses: tuple[str, ...] = ()


def make_invoice_number(
    period: str,
    sequence: int,
    generated_at: dt.datetime,
    number_format: str = "timestamped",
) -> str:
    period_code = period.replace("-", "")[-4:]
    calendar_month = period.replace("-", "")
    formats = {
        "timestamped": f"CNI-{period_code}-{generated_at.strftime('%d%H%M')}-{sequence:03d}",
        "monthly": f"CNI-{period_code}-{sequence:03d}",
        "calendar": f"INV-{calendar_month}-{sequence:04d}",
        "yearly": f"INV-{period[:4]}-{sequence:05d}",
    }
    try:
        return formats[number_format]
    except KeyError as exc:
        raise ValueError(f"Unknown invoice number format {number_format!r}") from exc


def _has_invoiceable_activity(frame: pd.DataFrame) -> bool:
    if frame.empty or float(frame["Cost"].fillna(0).sum()) <= 0:
        return False
    return bool(
        frame["IsToolUsageCharge"].fillna(False).any() or frame["IsConsumable"].fillna(False).any()
    )


def _contact_report(documents: list[InvoiceDocument], path: Path) -> Path:
    workbook = Workbook()
    totals_sheet = workbook.active
    totals_sheet.title = "PI Project Totals"
    headers = [
        "PI Name",
        "PI Email",
        "Billing Period",
        "Project Number",
        "Project Type",
        "Usage Amount",
        "Access Fee",
        "Total Amount",
    ]
    style_table_header(totals_sheet, 1, 1, headers)
    row = 1
    for document in documents:
        for project in document.projects:
            row += 1
            values = [
                document.pi_name,
                document.pi_email,
                document.period,
                project.project,
                project.application,
                project.usage_total,
                project.access_fee,
                project.total,
            ]
            for column, value in enumerate(values, 1):
                totals_sheet.cell(row, column, value)
                if column >= 6:
                    totals_sheet.cell(row, column).number_format = CURRENCY_FORMAT
    autosize_columns(totals_sheet, minimum=14, maximum=56)

    users_sheet = workbook.create_sheet("Tool Users")
    style_table_header(users_sheet, 1, 1, ["User", "Project Number", "Project Type"])
    seen: set[tuple[str, str, str]] = set()
    for document in documents:
        tool_lines = document.lines.loc[document.lines["IsToolUsageCharge"].fillna(False)]
        for _, line in tool_lines.iterrows():
            record = (
                str(line.get("User") or "").strip(),
                str(line.get("Project") or "").strip(),
                str(line.get("Application identifier") or "").strip(),
            )
            if record[0]:
                seen.add(record)
    for row_index, record in enumerate(sorted(seen), 2):
        for column, value in enumerate(record, 1):
            users_sheet.cell(row_index, column, value)
    autosize_columns(users_sheet, minimum=14, maximum=56)
    workbook.save(path)
    workbook.close()
    return path


def _archive(paths: list[Path], output_path: Path) -> Path:
    with zipfile.ZipFile(output_path, "w", zipfile.ZIP_DEFLATED) as archive:
        for path in sorted(paths):
            archive.write(path, arcname=path.name)
    return output_path


def calculate_invoices(
    csv_path: Path | pd.DataFrame,
    *,
    metadata: MetadataRepository,
    options: InvoiceOptions,
    progress: ProgressCallback | None = None,
    timezone: dt.tzinfo | None = None,
    generated_at: dt.datetime | None = None,
    gold_log_client: AngstromLogClient | None = None,
    customization: InvoiceCustomization | None = None,
) -> InvoiceCalculation:
    customization = customization or DEFAULT_INVOICE_CUSTOMIZATION
    projects = metadata.projects(use_cache=options.use_cache)
    tools = metadata.tools(use_cache=options.use_cache)
    tool_labs = metadata.tool_labs(use_cache=options.use_cache)
    adjustments = metadata.adjustments(use_cache=options.use_cache)
    consumables = metadata.consumable_labs(use_cache=options.use_cache)
    source = csv_path.copy() if isinstance(csv_path, pd.DataFrame) else pd.read_csv(csv_path)

    if "Cost" not in source:
        raise ValueError("Billing source is missing the Cost column")

    def total(frame):
        return float(pd.to_numeric(frame["Cost"], errors="coerce").sum())

    stages = {"Billing source": total(source)}
    source = exclude_waived_charges(source)
    stages["Waived charges removed"] = total(source)
    no_charge_projects = {name for name, project in projects.items() if project.get("no_charge")}
    source = source.loc[~source["Project"].isin(no_charge_projects)].copy()
    stages["No-charge projects removed"] = total(source)
    if source.empty:
        raise NoInvoiceableRows(
            "No invoiceable rows remain after excluding waived charges and no-charge projects."
        )
    prepared = prepare_usage_dataframe(
        source,
        consumable_labs=consumables,
        tools_by_id=tools,
        tool_labs=tool_labs,
        project_map=projects,
        adjustment_requests=adjustments,
        filter_invoice_quantities=True,
        audit=stages,
        apply_hourly_caps=options.apply_hourly_caps,
    )
    tool_ids = angstrom_tool_ids(tools)
    source_window = angstrom_source_window(source)
    usage_events: list[dict[str, object]] = []
    if tool_ids and source_window:
        usage_events = metadata.usage_events_for_tools(
            tool_ids,
            start=source_window[0],
            end=source_window[1],
        )
    reported_gold = reported_gold_usage(
        source,
        usage_events,
        tools_by_id=tools,
        projects_by_name=projects,
    )
    log_payload: list[dict[str, object]] = []
    log_source_status = "Angstrom log application is not configured"
    if gold_log_client and source_window:
        grace = dt.timedelta(minutes=30)
        log_start = min((usage.start - grace for usage in reported_gold), default=source_window[0])
        log_end = max((usage.end + grace for usage in reported_gold), default=source_window[1])
        try:
            log_payload = gold_log_client.fetch_gold_runs(log_start.date(), log_end.date())
            log_source_status = "Connected to Angstrom log application"
        except (requests.RequestException, TimeoutError, ValueError, RuntimeError):
            log_source_status = "Tool log unavailable; no gold deposition charges were added"
    elif gold_log_client:
        log_source_status = "No Angstrom usage rows were present in the uploaded CSV"
    gold_audit = build_gold_audit_report(
        reported_gold,
        logged_gold_runs(log_payload),
        source_status=log_source_status,
    )
    prepared = add_gold_deposition_charges(
        prepared,
        source=source,
        usage_events=usage_events,
        logged_thickness_by_event=billable_logged_thickness(gold_audit),
        tools_by_id=tools,
        projects_by_name=projects,
    )
    stages["Gold deposition"] = total(prepared)
    prepared = prepared.loc[~prepared["IsMissedReservation"].fillna(False)].copy()
    stages["Missed reservations removed"] = total(prepared)
    if prepared.empty:
        raise NoInvoiceableRows("No invoiceable rows remain after filtering the CSV.")
    pi_values = prepared["Project"].apply(lambda value: project_pi(str(value), projects))
    prepared["PI_key"] = pi_values.apply(lambda value: value.key)
    prepared["PI_name"] = pi_values.apply(lambda value: value.display_name)
    prepared["PI_email"] = pi_values.apply(lambda value: value.email)

    groups = [
        (key, group.copy())
        for key, group in prepared.groupby(["PI_key", "Period"], sort=True)
        if _has_invoiceable_activity(group)
    ]
    if not groups:
        raise NoInvoiceableRows("No invoice groups contain billable activity.")
    if generated_at is not None and generated_at.tzinfo is None:
        raise ValueError("generated_at must include timezone information")
    if generated_at is None:
        generated_at = (
            dt.datetime.now(timezone) if timezone is not None else dt.datetime.now().astimezone()
        )
    elif timezone is not None:
        generated_at = generated_at.astimezone(timezone)
    sequences: dict[str, int] = {}
    documents: list[InvoiceDocument] = []
    for index, ((pi_key, period), group) in enumerate(groups, 1):
        period = str(period)
        sequences[period] = sequences.get(period, 0) + 1
        name = str(group["PI_name"].iloc[0] or pi_key)
        email_values = group["PI_email"].fillna("").astype(str).str.strip()
        email = email_values.loc[email_values.ne("")].iloc[0] if email_values.ne("").any() else ""
        document = InvoiceDocument.from_frame(
            group,
            pi_key=str(pi_key),
            pi_name=name,
            pi_email=email,
            period=period,
            invoice_number=make_invoice_number(
                period,
                sequences[period],
                generated_at,
                customization.invoice_number_format,
            ),
            generated_at=generated_at,
            access_fee_by_application=(
                customization.access_fees if customization.include_access_fee else {}
            ),
        )
        documents.append(document)
        if progress:
            progress(index, len(groups), f"{name} {month_label(period)}")

    stages["Billable groups and lab rounding"] = sum(doc.usage_total for doc in documents)
    stages["Access fees"] = sum(doc.invoice_total for doc in documents)
    return InvoiceCalculation(tuple(documents), gold_audit, len(prepared), stages)


def calculation_progress(progress):
    if progress:
        return lambda index, count, message: progress(
            index, 2 * count + 2, f"Calculating · {message}"
        )
    return None


def generate_invoices(
    csv_path: Path | pd.DataFrame,
    output_dir: Path,
    *,
    metadata: MetadataRepository,
    options: InvoiceOptions,
    logo_path: Path | None = None,
    progress: ProgressCallback | None = None,
    timezone: dt.tzinfo | None = None,
    generated_at: dt.datetime | None = None,
    gold_log_client: AngstromLogClient | None = None,
    customization: InvoiceCustomization | None = None,
    po_rows: list[list[str]] | None = None,
    po_log: Callable[[str], None] | None = None,
) -> InvoiceResult:
    if not options.generate_excel and not options.generate_pdf:
        raise ValueError("Select at least one invoice output format.")
    customization = customization or DEFAULT_INVOICE_CUSTOMIZATION
    calculation = calculate_invoices(
        csv_path,
        metadata=metadata,
        options=options,
        progress=calculation_progress(progress),
        timezone=timezone,
        generated_at=generated_at,
        gold_log_client=gold_log_client,
        customization=customization,
    )
    calculation = assign_orders(calculation, po_rows, po_log)
    return render_invoices(
        calculation,
        output_dir,
        options=options,
        customization=customization,
        logo_path=logo_path,
        progress=progress,
    )


def assign_orders(calculation: InvoiceCalculation, po_rows, po_log=None) -> InvoiceCalculation:
    statuses = []
    documents = list(calculation.documents)
    if po_rows is not None:
        numbers, skipped = match_purchase_orders(po_rows, documents, statuses=statuses)
        documents = [
            replace(document, purchase_order=number) if number else document
            for document, number in zip(documents, numbers, strict=True)
        ]
        if po_log:
            po_log(
                f"PO lookup: {sum(bool(number) for number in numbers)} matched; "
                f"{skipped} ambiguous or partial-period matches skipped."
            )
    return replace(calculation, documents=tuple(documents), po_statuses=tuple(statuses))


def render_invoices(
    calculation: InvoiceCalculation,
    output_dir: Path,
    *,
    options: InvoiceOptions,
    customization: InvoiceCustomization,
    logo_path: Path | None = None,
    progress: ProgressCallback | None = None,
) -> InvoiceResult:
    documents = calculation.documents
    gold_audit = calculation.gold_audit
    generated_at = documents[0].generated_at
    output_dir.mkdir(parents=True, exist_ok=True)
    used_names: set[str] = set()
    files: list[Path] = []
    excel_count = pdf_count = 0
    count = len(documents)
    for index, document in enumerate(documents):
        if progress:
            progress(count + index, 2 * count + 2, f"Rendering invoice {index + 1} of {count}")
        name, period = document.pi_name, document.period
        base_name = f"{safe_filename(name)} {month_label(period)}"
        candidate = base_name
        suffix = 0
        while candidate in used_names:
            suffix += 1
            candidate = f"{base_name}_{suffix}"
        used_names.add(candidate)
        if options.generate_excel:
            files.append(render_invoice_workbook(document, output_dir / f"{candidate}.xlsx"))
            excel_count += 1
        if options.generate_pdf:
            files.append(
                render_invoice_pdf(
                    document,
                    output_dir / f"{candidate}.pdf",
                    logo_path=logo_path,
                    customization=customization,
                )
            )
            pdf_count += 1

    if progress:
        progress(2 * count, 2 * count + 2, "Building contact and gold audit reports")
    periods = sorted({document.period for document in documents})
    contact_name = (
        f"CNI-Nemo-Invoice-PI-Contacts-{month_label(periods[0])}.xlsx"
        if len(periods) == 1
        else f"CNI-Nemo-Invoice-PI-Contacts-{generated_at.strftime('%Y%m%d-%H%M%S')}.xlsx"
    )
    files.append(_contact_report(documents, output_dir / contact_name))
    audit_name = (
        f"CNI-Nemo-Gold-Deposition-Audit-{month_label(periods[0])}.xlsx"
        if len(periods) == 1
        else f"CNI-Nemo-Gold-Deposition-Audit-{generated_at.strftime('%Y%m%d-%H%M%S')}.xlsx"
    )
    files.append(render_gold_audit_workbook(gold_audit, output_dir / audit_name))
    if progress:
        progress(
            2 * count + 1,
            2 * count + 2,
            "Packaging downloads" if options.make_zip else "Checking downloads",
        )
    if options.make_zip:
        archive_name = (
            f"CNI-Nemo-Invoices-{month_label(periods[0])}.zip"
            if len(periods) == 1
            else f"CNI-Nemo-Invoices-{generated_at.strftime('%Y%m%d-%H%M%S')}.zip"
        )
        archive = _archive(files, output_dir / archive_name)
        for path in files:
            path.unlink(missing_ok=True)
        files = [archive]
    return InvoiceResult(
        files=tuple(files),
        invoice_count=len(documents),
        excel_count=excel_count,
        pdf_count=pdf_count,
        row_count=calculation.row_count,
        gold_audit_rows=len(gold_audit.rows),
        gold_audit_exceptions=gold_audit.exception_count,
    )
