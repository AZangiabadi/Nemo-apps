# Refactored NEMO Tools Hub

## Reviewing work

Open **Jobs** to see recent runs from the current browser session. The list
starts with jobs submitted after this upgrade. Signing out or losing the session
clears access through the list. Existing job URLs still use the app's usual
access controls. Keep download and job links private. Open a run for its files,
results and expandable log. Invoice runs also show the source and settings.

The Jobs page shows app-wide queue counts, pending cleanup and the most recent
worker signal. Refresh for an updated reading. Workers report every 15 seconds
during normal operation. After 60 seconds without a signal the page warns that
the worker may be offline. Integration indicators report configuration only.
They make no remote requests. The public health endpoint remains unchanged.

User and qualification imports default to a dry run. Review proposed changes,
repeated rows and issues, correct the spreadsheet if necessary, then submit the
reviewed file again with Dry run cleared to write records. The live run reads
records again and may see changes made since the dry run.

### Invoice review

**Preview invoices** runs the billing calculation and saves a private compressed
JSON snapshot under the job directory. The review shows the running charge
total from the input through exclusions, adjustments, caps, gold and fees.
Purchase order exceptions appear when lookup is enabled. The PI table uses
a unique email match from the previous month's saved NEMO revenue analysis
with the same session cap setting. That analysis uses default fees. Changes
of at least 25% in either direction are flagged when the baseline is positive.

**Generate reviewed invoices** accepts a completed preview once in the same
browser session. The worker renders its saved figures, invoice numbers, PO
assignments and audit data without repeating external lookups. To pick up
changes to the source, settings or purchase orders, run a fresh preview.
**Generate directly** still creates files in one step.

### Revenue comparisons

The yearly view and its CSV show consecutive-month and same-month prior-year
percentage changes. January compares against the previous December. Annual
comparisons use only closed calendar months with results in both years. Lab
comparisons require both breakdowns. Missing or nonpositive baselines have no
percentage change. Recorded zero revenue remains distinct from missing data.

### Upgrade and recovery

Back up the database and job directories before upgrading. Restart the web app
and worker on the same version together after active jobs finish. Startup
updates the SQLite schema automatically, clears payloads, errors and logs of
previously expired jobs, and queues any remaining expired directories for
cleanup. New expirations follow the same policy. Failed directory deletions
are logged and retried at the next cleanup. Saved revenue analyses remain
independent of job expiration.

Each claim has a unique identifier. An older worker cannot publish results
after reassignment. Interrupted read-only work can be requeued. Interrupted
live imports, account replacements and newsletter additions are marked failed
for manual review because some remote writes may have succeeded. Verify remote
records before resubmitting. A job with unreadable credentials fails separately
so the worker can continue processing the queue.

## Revenue Analysis

The Yearly revenue tab (`/tools/revenue/yearly`) stacks Cleanroom, SMCL, and
Electron Microscopy Lab revenue by calendar month, with previous/next year
navigation and CSV export. It reads saved monthly NEMO analyses and imported
Badger reports only; no API calculations are started by viewing a year.
Access fees and charges outside those three labs appear separately. Missing
analyses, future months, and older saved reports without lab data stay distinct
from recorded zero revenue. Monthly table links open the underlying analyses.

### Badger History

The revenue page automatically uses imported Badger records for covered months,
including Show analysis, Re-analyze, and previous/next navigation. No NEMO API
access is needed for those months. Badger CNI-local maps to CDG. Historical fees
and gold revenue are zero, as confirmed by the facility. Rows with rawcost or
cost equal to -1 are excluded; other credits and recorded discounts are retained.

Recorded Badger costs already include many session caps. They are never capped
again based solely on duration. An additional cap estimate is applied only to
positive equipment charges exceeding a known current tool cap when comparable
same-year/project-tier prices support uncapped linear billing. Existing final
cost adjustments are preserved proportionally. These current caps are a proxy,
not a reconstruction of every historical tariff. Both recorded revenue and the
estimated reduction are displayed; per-row changes include workbook provenance.
Lab mappings for retired tools are inferred; unresolved tools remain Unassigned.

Private workbooks are archived in `data/badger_sources/`; normalized transactions
and saved reports are in `data/badger.sqlite3`. Both are outside Git. Back up this
database and the source archive alongside the app's other persistent data.
To rebuild history from an entire source directory:

```bash
python -m nemo_app.reports.badger /path/to/badger_sources
```

Run that command in the same environment/data directory as the web app. Import
validates all workbooks before replacing the historical tables in one transaction.
Identical records repeated across files are deduplicated while repeated rows
within a file are retained. Re-importing the same files does not duplicate charges.

### NEMO Revenue

Open `/tools/revenue` for monthly calculated invoice revenue, daily charge and
gold-surcharge charts, lab/project-type totals, and PI spending rankings. Analysis
runs through the same `calculate_invoices` service used by Excel/PDF generation,
including waived/no-charge exclusions, adjustments, minimum-quantity filtering,
project/session caps, recorded gold deposition charges, and default access fees.
The session-cap checkbox defaults off to match the invoice form; project caps
and the BET limit of 9 billable hours per user per calendar day still apply. Custom invoice fee overrides are not
inferred from previously generated documents.

Charts represent calculated invoice amounts, not collected payments. Daily
charges use their billing completion date; monthly access fees are allocated
to month-end. Gold surcharge revenue is already included in total revenue.
CSV export includes all PI rankings and daily/project-type totals. Results are
saved in the persistent database independently of background-job retention.
Show analysis loads the saved month/cap-setting result without calling NEMO.
Previous/next month arrows also load saved results; Next stops at the current month.
Re-analyze uses the protected billing API token and replaces the saved result
only after successful completion. Existing completed revenue jobs are migrated
to saved results automatically. The original calculation timestamp is retained.
Lab totals use final invoice lab assignments and exclude access fees; gold and
associated staff charges remain in their assigned lab. Older saved reports
without lab totals remain viewable and require Re-analyze once for this breakdown.

## NEMO Lookup Data

Invoices and financial reports use tool categories from `tools/` for lab
classification, with local historical tool mappings as fallbacks. Active lab
user reports use the same category rules. Consumable lab policy maps category
names from `consumable_categories/` to labs; category IDs are resolved at runtime.
Unknown consumable categories are not assigned a lab by this lookup.

User imports resolve account types, project types, and billing categories by
name from `account_types/`, `project_types/`, and `billing/rate_categories/`.
Qualification imports resolve the existing `24hrs Access` policy by name from
`qualification_levels/`. Missing or ambiguous required lookup names stop imports
before writes. Import tokens need read access to these endpoints in addition to
their existing record creation/update permissions. User type codes remain fixed
serializer choices; they are separate from the API account-type records.

Session caps, project caps, fees, subsidies, and gold surcharge rules remain
local billing policy.

## Newsletter Sync

To reuse a server-managed key, set `MAILCHIMP_API_KEY` in the private V2 `.env`
file, then recreate the web and worker containers with the production Compose
files. The Newsletter Sync page will show that a saved key is configured without
displaying the key. If unset, the page accepts a per-comparison key instead.

Open `/tools/newsletter` and enter a Mailchimp Marketing API key in the protected
form, along with the target audience ID (CNI default: `9205f7ea97`). The comparison
uses fresh active NEMO users and the complete Mailchimp audience, matching unique
normalized email addresses. It does not send messages or change subscriptions.
The review shows last NEMO login and last attributed tool use across the available
usage history, in the configured facility timezone, including ongoing usage.
Unavailable tool history is labeled explicitly rather than treated as no activity.
The review page lets an operator select missing contacts, confirm their newsletter
permission, and record where it was obtained. Confirmation email (`pending`) is
the default action. Direct subscription is available only for an audience without
double opt-in and still requires recorded permission. Existing contacts are
always skipped, including unsubscribed, bounced, and pending contacts. Each action
rechecks the user's active status and current audience membership before a
create-only request. Failed or interrupted jobs may have partially completed;
review their per-contact logs and run a fresh comparison before retrying.

Mailchimp credentials are encrypted in the job database and never returned by
the job status API. Comparison jobs retain encrypted credentials for approved
follow-ups until job expiration; other completed/failed jobs discard credentials.
The existing cleanup task removes retained comparison credentials on expiration.
Newsletter opt-in must be collected separately (for example during onboarding);
an active NEMO account is not itself a record of newsletter consent.

Invoice generation defaults to fetching a selected month from
`/api/billing/billing_data/`, using the protected read-only service token.
The token's NEMO account needs `NEMO.use_billing_api`. Projects marked
`no_charge` are excluded from API billing and CSV invoice input. CSV upload
remains available as an alternative. API jobs provide `billing_source.csv`
alongside the invoice files for reviewing the fetched quantities, rates, and
costs. The existing invoice caps, access fees, and appearance settings apply
to either input source.

### Private Google Sheet purchase-order lookup

To enable PO lookup for invoice jobs, add `compose.po.yaml` after your existing
Compose files. Set `NEMO_PO_SPREADSHEET_ID`, `NEMO_PO_SHEET_TAB`, and
`NEMO_PO_HOST_KEY_FILE` in the local Compose environment. The latter must be
an absolute path to a private, owner-readable service account JSON file outside
the repository. Grant the service account Viewer access to the spreadsheet
without publishing it. The override mounts the key read-only in the worker
only; no Google credentials are needed in the web service.

Use the columns `Institution Name`, `PI Name`, `PO No.`, `Valid (Yes/No)`,
`Starts`, and `Ends` in A:F. Keep PO numbers as text to preserve leading
zeros. An exact normalized PI name and one applicable PO are required, and
only single-project External Academic invoices get a PO. NEMO may not supply
the institution, so the lookup does not infer it from an email domain. Optional
dates must cover the whole billing month and use YYYY-MM-DD or M/D/YYYY.
Ambiguous or partial-period matches are omitted and counted in the job log.
If Google cannot be reached or the sheet headers change, the configured job
fails rather than silently issuing invoices without the PO lookup.

Detailed Financials, Usage Cap Analysis, User PI Report, and Missed Reservations
also default to a selected month from the billing API, with CSV upload retained.
These use the same read-only service token and `NEMO.use_billing_api` permission;
each API report includes a downloadable `billing_source.csv` audit file. The
financial reports exclude no-charge projects and waived charges. Missed
Reservations includes no-charge projects and waived missed-reservation records
because it reports reservation activity, not invoiceable revenue. It reflects
the missed-reservation records supplied by NEMO's billing API, not every
reservation or cancellation. Active Lab Users remains a current-state API report.

This is an isolated, from-scratch rewrite of the NEMO application. The legacy
Python files in the repository root are intentionally untouched, so this version
can be tested and rolled out without disrupting the current app.

The rewrite provides the same application areas: invoice generation, Excel to
PDF conversion, user/account/project import, account/project replacement,
detailed financial reporting, usage-cap analysis, user/PI reporting, missed
reservations, active lab users, and the jumbotron dashboard.

## Why this structure is easier to maintain

- One `NemoClient` owns authentication, pagination, retries, timeouts, and dry-run writes.
- Billing rules live in one framework-independent package.
- Excel and PDF invoices consume the same `InvoiceDocument`; totals are calculated once.
- Flask routes only validate requests and enqueue work.
- A separate worker executes durable SQLite jobs; web restarts do not lose queued work.
- Operator API tokens are encrypted at rest and removed when a job finishes.
- Configuration, paths, retention, and cache timing come from one typed settings object.
- Feature modules are small enough to review without navigating one multi-thousand-line file.

See [Architecture](docs/ARCHITECTURE.md), [Development](docs/DEVELOPMENT.md), and
[Migration](docs/MIGRATION.md) for the design rules and rollout order.

## Local setup

Install the locked dependencies from this directory:

```bash
uv sync --frozen
```

The checked-in `.python-version` keeps local development and production on
Python 3.12.13.

Start the durable worker:

```bash
uv run nemo-tools-worker
```

In a second terminal, start the web application:

```bash
uv run nemo-tools-web
```

Open `https://127.0.0.1:8000`. The development command uses a temporary local
TLS certificate. An application password is optional in development but strongly
recommended whenever the service is reachable by another computer.

## Local Docker test alongside the legacy app

Keep the production hostname and its ports unchanged while testing v2. After
creating `.env` from `.env.example`, start only the v2 web and worker services
with the local override:

```bash
docker compose -p nemo-tools-v2-local \
  -f compose.yaml -f compose.local.yaml \
  up -d --build web worker
```

Open `http://127.0.0.1:8001`. The override publishes v2 only on the local
loopback interface; it does not start Caddy or claim host ports 80 and 443.

Inspect or stop this isolated stack with:

```bash
docker compose -p nemo-tools-v2-local \
  -f compose.yaml -f compose.local.yaml \
  logs -f web worker

docker compose -p nemo-tools-v2-local \
  -f compose.yaml -f compose.local.yaml \
  down
```

## Quality checks

```bash
uv run python -m unittest discover -s tests -v
uv run ruff format --check src tests
uv run ruff check src tests
uv run pip-audit --path .venv/lib/python3.12/site-packages --progress-spinner off
```

The tests cover billing behavior, exact-cent cap allocation, invoice agreement,
spreadsheet imports, report workbooks, encrypted durable jobs, a real worker
conversion, authentication/CSRF, upload queueing, and all web pages.

The same checks and a production container build run automatically in GitHub
Actions for v2 pull requests and changes to `main`. Dependabot checks the Python,
Docker, and GitHub Actions dependencies weekly.

## Production with Docker Compose

Create the production environment file and replace every placeholder:

```bash
cp .env.example .env
uv run python -c "import secrets; print(secrets.token_urlsafe(48))"
uv run python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

Then validate and start the stack:

```bash
docker compose -p nemo-tools-v2-production \
  -f compose.yaml -f compose.local.yaml -f compose.production.yaml \
  config --quiet

docker compose -p nemo-tools-v2-production \
  -f compose.yaml -f compose.local.yaml -f compose.production.yaml \
  up -d --build

docker compose -p nemo-tools-v2-production \
  -f compose.yaml -f compose.local.yaml -f compose.production.yaml \
  ps
```

The stack runs Caddy for HTTPS, Gunicorn for web requests, and a separate worker.
Caddy publishes production ports 80 and 443. The local override also publishes
the web service on `127.0.0.1:8001` for host-only diagnostics. Web and worker
processes run as a non-root user and share `./data` for SQLite, input files,
outputs, encrypted secrets, and cache. The production override reuses the
existing `nemo-apps_caddy_data` and `nemo-apps_caddy_config` volumes.

During the rollback window, the legacy application may remain running without
public traffic. To return traffic to it:

```bash
docker compose -p nemo-tools-v2-production \
  -f compose.yaml -f compose.local.yaml -f compose.production.yaml \
  stop proxy

cd ..
docker compose -p nemo-apps -f docker-compose.yml start caddy
```

Production mode refuses to start without a long Flask secret, an app password, a
Fernet job key, and an HTTPS NEMO base URL. `NEMO_JUMBOTRON_API_TOKEN` is optional;
without it, only the jumbotron is unavailable.

Set `NEMO_READ_ONLY_API_TOKEN` to a NEMO service-account token with only the
required `Can view` model permissions. When configured, invoice generation,
detailed financials, user/PI reports, and active-user reports use it without
asking the operator for an API token. Write-capable import and replacement jobs
never use this token and continue to require an operator token. The NEMO client
also rejects `POST` and `PATCH` calls whenever it is using the read-only token.

For a dedicated kiosk, set `NEMO_JUMBOTRON_KIOSK_TOKEN` to a separate random
secret of at least 32 characters and launch:

```text
https://tools.example.edu/jumbotron?kiosk_token=THE_KIOSK_TOKEN
```

The server exchanges that URL for a browser session and immediately redirects
to the clean `/jumbotron` URL. That session can access only `/jumbotron` and its
live-data endpoint; all other tools still require `NEMO_APP_ACCESS_PASSWORD`.
Do not reuse the main application password as the kiosk token.

The jumbotron auto-scroll defaults match the legacy app: one pixel every 50 ms.
Adjust `NEMO_JUMBOTRON_SCROLL_STEP_PX` or
`NEMO_JUMBOTRON_SCROLL_INTERVAL_MS` to change its display speed.

## Angstrom gold audit

Set `ANGSTROM_LOG_APP_URL` to the private HTTPS address of the Angstrom gold
thickness dashboard. The Tools home page's Gold Thickness Tracker entry mirrors
the existing dashboard under the NEMO Tools origin. The server relays its page
and the fixed scan creation/status API endpoints through its private connection;
visitors need only the NEMO Tools login and network access to the Tools server,
not Tailscale on their browser device. Scan POSTs require the app CSRF token.
Browser credentials are not forwarded to the Pi, redirects are not followed,
and no general-purpose proxy or additional public Pi endpoint is created.
Each invoice run adds a gold-deposition audit workbook
to the output ZIP. The workbook compares Au thickness reported in NEMO usage
events with the closest same-instrument log records, highlights mismatches and
missing reports, and totals both measurements.
Invoices and revenue analysis bill reliable matched tool-log thickness at
$1.10/nm. Missing, ambiguous, or warning-flagged log matches fall back to the
user-reported Au thickness. An unavailable/unconfigured logger also falls back
to user input. The audit Notes column records the billing source. Log queries
cover full usage sessions, including sessions spanning midnight. Previously
generated invoices and saved analyses retain their original amounts until rerun.

## Data lifecycle

Completed and failed job directories are retained for 14 days by default. The
worker performs cleanup at startup and every 24 hours. Change
`NEMO_OUTPUT_RETENTION_DAYS` when local data-retention policy requires a different
window. Back up `data/jobs.sqlite3` and the configured `NEMO_JOB_SECRET_KEY`
together if pending jobs must survive a host migration.
