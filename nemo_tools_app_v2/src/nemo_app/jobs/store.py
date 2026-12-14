from __future__ import annotations

import datetime as dt
import json
import os
import sqlite3
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from cryptography.fernet import Fernet, InvalidToken

from nemo_app.config import AppConfig

from .models import Job


def _now() -> str:
    return dt.datetime.now(dt.UTC).isoformat(timespec="seconds")


def _json_default(value: object) -> object:
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, (dt.date, dt.datetime)):
        return value.isoformat()
    if isinstance(value, (set, tuple)):
        return list(value)
    raise TypeError(f"{type(value).__name__} is not JSON serializable")


def _json_dumps(value: object) -> str:
    return json.dumps(value, default=_json_default, separators=(",", ":"))


class SecretCipher:
    def __init__(self, *, key: str = "", key_path: Path | None = None):
        if key:
            key_bytes = key.encode()
        elif key_path and key_path.exists():
            key_bytes = key_path.read_bytes().strip()
        elif key_path:
            key_path.parent.mkdir(parents=True, exist_ok=True)
            key_bytes = Fernet.generate_key()
            try:
                descriptor = os.open(
                    key_path,
                    os.O_WRONLY | os.O_CREAT | os.O_EXCL,
                    0o600,
                )
            except FileExistsError:
                key_bytes = key_path.read_bytes().strip()
            else:
                with os.fdopen(descriptor, "wb") as handle:
                    handle.write(key_bytes)
        else:
            key_bytes = Fernet.generate_key()
        try:
            self._fernet = Fernet(key_bytes)
        except (ValueError, TypeError) as exc:
            raise ValueError("NEMO_JOB_SECRET_KEY is not a valid Fernet key") from exc

    def encrypt(self, secrets: dict[str, str]) -> bytes:
        return self._fernet.encrypt(_json_dumps(secrets).encode())

    def decrypt(self, value: bytes | None) -> dict[str, str]:
        if not value:
            return {}
        try:
            payload = json.loads(self._fernet.decrypt(value).decode())
        except (InvalidToken, json.JSONDecodeError) as exc:
            raise ValueError("Unable to decrypt job secrets with the configured key") from exc
        return {str(key): str(item) for key, item in payload.items()}


class LostClaim(RuntimeError):
    """The job is no longer assigned to this execution."""


class JobStore:
    def __init__(self, path: Path, *, cipher: SecretCipher):
        self.path = path
        self.cipher = cipher
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._initialize()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA busy_timeout=30000")
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("PRAGMA foreign_keys=ON")
        return connection

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        connection = self._connect()
        try:
            with connection:
                yield connection
        finally:
            connection.close()

    def _initialize(self) -> None:
        with self._connection() as connection:
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS worker_status (
                    id INTEGER PRIMARY KEY, seen TEXT NOT NULL, po_enabled INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS cleanup_queue (job_id TEXT PRIMARY KEY);
                CREATE TABLE IF NOT EXISTS jobs (
                    id TEXT PRIMARY KEY,
                    kind TEXT NOT NULL,
                    status TEXT NOT NULL,
                    title TEXT NOT NULL,
                    summary TEXT NOT NULL DEFAULT '',
                    current INTEGER NOT NULL DEFAULT 0,
                    total INTEGER NOT NULL DEFAULT 0,
                    payload_json TEXT NOT NULL DEFAULT '{}',
                    secrets_encrypted BLOB,
                    result_json TEXT NOT NULL DEFAULT '{}',
                    error TEXT NOT NULL DEFAULT '',
                    created_at TEXT NOT NULL,
                    started_at TEXT NOT NULL DEFAULT '',
                    finished_at TEXT NOT NULL DEFAULT '',
                    worker_id TEXT NOT NULL DEFAULT '',
                    heartbeat_at TEXT NOT NULL DEFAULT ''
                );
                CREATE INDEX IF NOT EXISTS jobs_status_created
                    ON jobs(status, created_at);
                CREATE TABLE IF NOT EXISTS job_logs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
                    created_at TEXT NOT NULL,
                    message TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS job_logs_job ON job_logs(job_id, id);
                CREATE TABLE IF NOT EXISTS revenue_snapshots (
                    period TEXT NOT NULL,
                    hourly_caps INTEGER NOT NULL,
                    report_json TEXT NOT NULL,
                    job_order INTEGER NOT NULL,
                    PRIMARY KEY (period, hourly_caps)
                );
                """
            )
            connection.execute("BEGIN IMMEDIATE")
            columns = {row["name"] for row in connection.execute("PRAGMA table_info(jobs)")}
            if "heartbeat_at" not in columns:
                connection.execute(
                    "ALTER TABLE jobs ADD COLUMN heartbeat_at TEXT NOT NULL DEFAULT ''"
                )
            if "owner" not in columns:
                connection.execute("ALTER TABLE jobs ADD COLUMN owner TEXT NOT NULL DEFAULT ''")
                connection.execute(
                    "INSERT OR IGNORE INTO cleanup_queue SELECT id FROM jobs WHERE status='expired'"
                )
                self._scrub_expired(connection)
            connection.execute("CREATE INDEX IF NOT EXISTS jobs_owner ON jobs(owner, created_at)")
            for row in connection.execute(
                "SELECT id, result_json FROM jobs WHERE kind='revenue' AND status='completed'"
            ).fetchall():
                self._save_revenue_snapshot(connection, row["id"], json.loads(row["result_json"]))

    @staticmethod
    def _save_revenue_snapshot(
        connection: sqlite3.Connection, job_id: str, result: dict[str, Any]
    ) -> None:
        job = connection.execute(
            "SELECT rowid AS job_order, kind FROM jobs WHERE id=?", (job_id,)
        ).fetchone()
        if not job or job["kind"] != "revenue":
            return
        report = result.get("data", {})
        if not report.get("period") or not report.get("generated_at"):
            return
        connection.execute(
            """
            INSERT INTO revenue_snapshots (period, hourly_caps, report_json, job_order)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(period, hourly_caps) DO UPDATE SET
                report_json=excluded.report_json, job_order=excluded.job_order
            WHERE excluded.job_order > revenue_snapshots.job_order
            """,
            (
                report["period"],
                int(bool(report.get("apply_hourly_caps"))),
                _json_dumps(report),
                job["job_order"],
            ),
        )

    def revenue_snapshot(self, period: str, *, hourly_caps: bool) -> dict[str, Any] | None:
        with self._connection() as connection:
            row = connection.execute(
                "SELECT report_json FROM revenue_snapshots WHERE period=? AND hourly_caps=?",
                (period, int(hourly_caps)),
            ).fetchone()
        return json.loads(row["report_json"]) if row else None

    def enqueue(
        self,
        kind: str,
        *,
        payload: dict[str, Any],
        secrets: dict[str, str] | None = None,
        title: str | None = None,
        job_id: str | None = None,
        owner: str = "",
    ) -> str:
        identifier = job_id or str(uuid.uuid4())
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute(
                """
                INSERT INTO jobs (
                    id, kind, status, title, payload_json, secrets_encrypted, created_at, owner
                ) VALUES (?, ?, 'pending', ?, ?, ?, ?, ?)
                """,
                (
                    identifier,
                    kind,
                    title or kind.replace("_", " ").title(),
                    _json_dumps(payload),
                    self.cipher.encrypt(secrets) if secrets else None,
                    _now(),
                    owner,
                ),
            )
            self._insert_log(connection, identifier, "Job queued")
        return identifier

    @staticmethod
    def _insert_log(
        connection: sqlite3.Connection,
        job_id: str,
        message: str,
        *,
        created_at: str | None = None,
    ) -> str:
        timestamp = created_at or _now()
        connection.execute(
            "INSERT INTO job_logs(job_id, created_at, message) VALUES (?, ?, ?)",
            (job_id, timestamp, str(message)),
        )
        return timestamp

    def _job(self, row: sqlite3.Row, *, secrets: dict[str, str] | None = None) -> Job:
        return Job(
            id=row["id"],
            kind=row["kind"],
            status=row["status"],
            title=row["title"],
            summary=row["summary"],
            current=row["current"],
            total=row["total"],
            payload=json.loads(row["payload_json"]),
            result=json.loads(row["result_json"]),
            error=row["error"],
            created_at=row["created_at"],
            started_at=row["started_at"],
            finished_at=row["finished_at"],
            worker_id=row["worker_id"],
            secrets=secrets or {},
        )

    def get(self, job_id: str) -> Job | None:
        with self._connection() as connection:
            row = connection.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        return self._job(row) if row else None

    def get_secrets(self, job_id: str) -> dict[str, str]:
        """Load encrypted credentials internally for an approved follow-up job."""
        with self._connection() as connection:
            row = connection.execute(
                "SELECT secrets_encrypted FROM jobs "
                "WHERE id = ? AND kind='newsletter_compare' AND status='completed'",
                (job_id,),
            ).fetchone()
        if row is None:
            raise ValueError("The original job is no longer available. Run a new comparison.")
        return self.cipher.decrypt(row["secrets_encrypted"])

    def claim_next(self, worker_id: str) -> Job | None:
        while True:
            with self._connection() as connection:
                connection.execute("BEGIN IMMEDIATE")
                row = connection.execute(
                    "SELECT * FROM jobs WHERE status='pending' ORDER BY created_at,rowid LIMIT 1"
                ).fetchone()
                if row is None:
                    return None
                started = _now()
                try:
                    secrets = self.cipher.decrypt(row["secrets_encrypted"])
                except ValueError:
                    error = "Cannot read job credentials. Check the worker key and resubmit."
                    connection.execute(
                        "UPDATE jobs SET status='failed',summary='Job failed',error=?,"
                        "finished_at=?,secrets_encrypted=NULL WHERE id=?",
                        (error, started, row["id"]),
                    )
                    self._insert_log(connection, row["id"], error)
                    continue
                claim = f"{worker_id}/{uuid.uuid4().hex}"
                connection.execute(
                    "UPDATE jobs SET status='running',started_at=?,heartbeat_at=?,"
                    "worker_id=? WHERE id=?",
                    (started, started, claim, row["id"]),
                )
                updated = connection.execute(
                    "SELECT * FROM jobs WHERE id=?", (row["id"],)
                ).fetchone()
                return self._job(updated, secrets=secrets)

    def heartbeat(self, job: Job | None = None) -> None:
        with self._connection() as connection:
            now = _now()
            connection.execute(
                "INSERT OR REPLACE INTO worker_status VALUES(1,?,?)",
                (now, bool(os.getenv("NEMO_PO_SPREADSHEET_ID", "").strip())),
            )
            if job:
                self._check(
                    connection.execute(
                        "UPDATE jobs SET heartbeat_at=? WHERE id=? AND worker_id=? AND "
                        "status='running'",
                        (now, job.id, job.worker_id),
                    )
                )

    @staticmethod
    def _check(cursor: sqlite3.Cursor) -> None:
        if cursor.rowcount != 1:
            raise LostClaim("This job has been reassigned or stopped")

    def append_log(self, job_id: str, message: str, *, worker_id: str) -> None:
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            self._check(
                connection.execute(
                    "UPDATE jobs SET heartbeat_at=? WHERE id=? AND status='running' AND "
                    "worker_id=?",
                    (_now(), job_id, worker_id),
                )
            )
            self._insert_log(connection, job_id, message)

    def logs(self, job_id: str, *, limit: int = 400) -> list[str]:
        with self._connection() as connection:
            rows = connection.execute(
                "SELECT message FROM job_logs WHERE job_id=? ORDER BY id DESC LIMIT ?",
                (job_id, limit),
            ).fetchall()
        return [row["message"] for row in reversed(rows)]

    def progress(
        self, job_id: str, current: int, total: int, summary: str, *, worker_id: str
    ) -> None:
        with self._connection() as connection:
            cursor = connection.execute(
                """
                UPDATE jobs SET current=?, total=?, summary=?, heartbeat_at=?
                WHERE id=? AND status='running' AND worker_id=?
                """,
                (max(0, current), max(0, total), summary, _now(), job_id, worker_id),
            )
            self._check(cursor)

    def complete(
        self, job_id: str, *, worker_id: str, summary: str, result: dict[str, Any]
    ) -> None:
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            cursor = connection.execute(
                """
                UPDATE jobs SET status='completed', current=total, summary=?, result_json=?,
                    secrets_encrypted=CASE WHEN kind='newsletter_compare'
                        THEN secrets_encrypted ELSE NULL END, finished_at=?
                WHERE id=? AND status='running' AND worker_id=?
                """,
                (summary, _json_dumps(result), _now(), job_id, worker_id),
            )
            self._check(cursor)
            self._save_revenue_snapshot(connection, job_id, result)
            self._insert_log(connection, job_id, summary)

    def fail(
        self, job_id: str, *, worker_id: str, error: str, log_message: str | None = None
    ) -> None:
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            cursor = connection.execute(
                """
                UPDATE jobs SET status='failed', summary='Job failed', error=?,
                    secrets_encrypted=NULL, finished_at=?
                WHERE id=? AND status='running' AND worker_id=?
                """,
                (error, _now(), job_id, worker_id),
            )
            self._check(cursor)
            self._insert_log(connection, job_id, log_message or error)

    def recover_stale_jobs(self, stale_seconds: int) -> int:
        cutoff = (dt.datetime.now(dt.UTC) - dt.timedelta(seconds=max(60, stale_seconds))).isoformat(
            timespec="seconds"
        )
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            rows = connection.execute(
                "SELECT id,kind,payload_json FROM jobs WHERE status='running' AND heartbeat_at < ?",
                (cutoff,),
            ).fetchall()
            for row in rows:
                # Remote writes may have succeeded before a crash. Never replay them blindly.
                unsafe = row["kind"] == "newsletter_add" or (
                    row["kind"] in {"user_import", "qualification_import", "replacement"}
                    and not json.loads(row["payload_json"]).get("dry_run", True)
                )
                if unsafe:
                    error = "Worker interrupted. Check remote changes before resubmitting."
                    connection.execute(
                        "UPDATE jobs SET status='failed',error=?,summary=?,finished_at=?,"
                        "secrets_encrypted=NULL WHERE id=?",
                        (error, error, _now(), row["id"]),
                    )
                else:
                    connection.execute(
                        "UPDATE jobs SET status='pending',worker_id='',started_at='',"
                        "heartbeat_at='',current=0,total=0,summary='Recovered after a "
                        "worker interruption' WHERE id=?",
                        (row["id"],),
                    )
            return len(rows)

    @staticmethod
    def _scrub_expired(connection):
        connection.execute(
            "DELETE FROM job_logs WHERE job_id IN (SELECT job_id FROM cleanup_queue)"
        )
        connection.execute(
            "UPDATE jobs SET payload_json='{}',result_json='{}',secrets_encrypted=NULL,"
            "error='',summary='Files and details have expired',owner='' WHERE id IN (SELECT "
            "job_id FROM cleanup_queue)"
        )

    def expire_before(self, cutoff: dt.datetime) -> list[str]:
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute(
                "INSERT OR IGNORE INTO cleanup_queue SELECT id FROM jobs WHERE status IN "
                "('completed','failed') AND finished_at < ?",
                (cutoff.astimezone(dt.UTC).isoformat(timespec="seconds"),),
            )
            connection.execute(
                "UPDATE jobs SET status='expired' WHERE id IN (SELECT job_id FROM cleanup_queue)"
            )
            self._scrub_expired(connection)
            return [row[0] for row in connection.execute("SELECT job_id FROM cleanup_queue")]

    def cleaned(self, job_id: str):
        with self._connection() as connection:
            connection.execute("DELETE FROM cleanup_queue WHERE job_id=?", (job_id,))

    def recent(self, owner: str, offset: int = 0):
        with self._connection() as connection:
            return connection.execute(
                "SELECT id,title,status,summary,created_at FROM jobs WHERE owner=? AND "
                "owner<>'' ORDER BY created_at DESC,rowid DESC LIMIT 26 OFFSET ?",
                (owner, offset),
            ).fetchall()

    def health(self):
        with self._connection() as connection:
            worker = connection.execute("SELECT * FROM worker_status").fetchone()
            counts = dict(
                connection.execute(
                    "SELECT status,count(*) FROM jobs WHERE status IN ('running','pending') "
                    "GROUP BY status"
                )
            )
            retries = connection.execute("SELECT count(*) FROM cleanup_queue").fetchone()[0]
        return dict(
            counts=counts,
            retries=retries,
            worker=worker,
            online=bool(
                worker
                and dt.datetime.now(dt.UTC) - dt.datetime.fromisoformat(worker["seen"])
                < dt.timedelta(seconds=60)
            ),
        )

    def approve_preview(self, job_id: str, owner: str) -> bool:
        with self._connection() as connection:
            return (
                connection.execute(
                    "UPDATE jobs SET kind='invoice_render',title='Invoice generation',"
                    "status='pending',"
                    "summary='Approved for generation',current=0,total=0,finished_at='',"
                    "started_at='',worker_id='' "
                    "WHERE id=? AND kind='invoice_preview' AND status='completed' AND "
                    "owner=? AND owner<>''",
                    (job_id, owner),
                ).rowcount
                == 1
            )


def create_job_store(config: AppConfig) -> JobStore:
    config.ensure_directories()
    cipher = SecretCipher(
        key=config.job_secret_key,
        key_path=None if config.job_secret_key else config.data_dir / "job_secret.key",
    )
    return JobStore(config.database_path, cipher=cipher)
