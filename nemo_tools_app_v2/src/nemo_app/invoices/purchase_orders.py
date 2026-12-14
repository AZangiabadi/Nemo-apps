from __future__ import annotations

import datetime as dt
import re
from pathlib import Path
from urllib.parse import quote

from google.auth.exceptions import GoogleAuthError
from google.auth.transport.requests import AuthorizedSession
from google.oauth2.service_account import Credentials
from requests import RequestException

from nemo_app.billing.invoice_model import InvoiceDocument
from nemo_app.nemo.billing import billing_month_dates


def fetch_po_rows(key: Path, spreadsheet: str, tab: str) -> list[list[str]]:
    address = (
        "https://sheets.googleapis.com/v4/spreadsheets/"
        + quote(spreadsheet, safe="")
        + "/values/"
        + quote("'" + tab.replace("'", "''") + "'!A:F", safe="")
    )
    try:
        credentials = Credentials.from_service_account_file(
            str(key), scopes=["https://www.googleapis.com/auth/spreadsheets.readonly"]
        )
        with AuthorizedSession(credentials) as session:
            response = session.get(address, timeout=20)
            response.raise_for_status()
            return response.json().get("values", [])
    except (GoogleAuthError, OSError, RequestException, ValueError):
        raise ValueError(
            "Could not read the private PO spreadsheet. Check access and settings."
        ) from None


def _name(value: str) -> str:
    value = " ".join(value.casefold().split())
    if "," in value:
        last, first = value.split(",", 1)
        value = f"{first.strip()} {last.strip()}"
    return value


def _date(value: str) -> dt.date | None:
    if not value:
        return None
    for pattern in ("%Y-%m-%d", "%m/%d/%Y", "%m/%d/%y"):
        try:
            return dt.datetime.strptime(value, pattern).date()
        except ValueError:
            continue
    raise ValueError("PO dates must be YYYY-MM-DD or M/D/YYYY.")


def match_purchase_orders(
    rows: list[list[str]], documents: list[InvoiceDocument], *, statuses: list[str] | None = None
) -> tuple[list[str], int]:
    statuses = [] if statuses is None else statuses
    expected = ["institution name", "pi name", "po no.", "valid (yes/no)", "starts", "ends"]
    if not rows or [str(cell).strip().lower() for cell in rows[0][:6]] != expected:
        raise ValueError("The PO spreadsheet headers do not match the expected six columns.")
    entries: dict[str, list[tuple[str, str, str, str]]] = {}
    for row in rows[1:]:
        institution, pi, po, valid, starts, ends = (
            [str(cell).strip() for cell in row[:6]] + [""] * 6
        )[:6]
        if (
            institution
            and pi
            and pi.casefold() != "pi name"
            and valid.casefold() == "yes"
            and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9 ./_-]{0,99}", po)
        ):
            entries.setdefault(_name(pi), []).append((institution.casefold(), po, starts, ends))

    identities: dict[str, set[str]] = {}
    for document in documents:
        identities.setdefault(_name(document.pi_name), set()).add(document.pi_key)
    result, skipped = [], 0
    for document in documents:
        name = _name(document.pi_name)
        candidates = entries.get(name, [])
        if {project.application for project in document.projects} != {"External Academic"}:
            result.append("")
            statuses.append("Not eligible")
            continue
        if not candidates:
            result.append("")
            statuses.append("Missing")
            continue
        first, last = billing_month_dates(document.period)
        matches = set()
        reason = "Ambiguous"
        outside = set()
        uncertain = len(identities[name]) != 1 or len(document.projects) != 1
        for institution, po, starts, ends in candidates:
            try:
                start, end = _date(starts), _date(ends)
                if start and end and start > end:
                    uncertain = True
                    reason = "Invalid dates"
                elif (start and start > last) or (end and end < first):
                    outside.add("Expired" if end and end < first else "Not started")
                    continue
                elif (start and start > first) or (end and end < last):
                    uncertain = True
                    reason = "Partial period"
                else:
                    matches.add((institution, po))
            except ValueError:
                uncertain = True
                reason = "Invalid dates"
        if not uncertain and len(matches) == 1:
            result.append(next(iter(matches))[1])
            statuses.append("Matched")
        else:
            result.append("")
            statuses.append(reason if uncertain or matches else " / ".join(sorted(outside)))
            skipped += int(uncertain or len(matches) > 1)
    return result, skipped
