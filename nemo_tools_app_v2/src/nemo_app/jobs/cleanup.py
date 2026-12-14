from __future__ import annotations

import datetime as dt
import logging
import shutil

from nemo_app.config import AppConfig

from .store import JobStore, create_job_store


def cleanup(config: AppConfig, *, store: JobStore | None = None) -> int:
    store = store or create_job_store(config)
    cutoff = dt.datetime.now(dt.UTC) - dt.timedelta(days=config.output_retention_days)
    identifiers = store.expire_before(cutoff)
    removed = 0
    for job_id in identifiers:
        path = config.jobs_dir / job_id
        if path.parent != config.jobs_dir or path.name in {"", "..", "."}:
            logging.error("Skipping invalid job directory for %r", job_id)
            continue
        try:
            shutil.rmtree(path)
        except FileNotFoundError:
            if path.exists():
                continue
        except OSError:
            logging.exception("Will retry cleanup for job %s", job_id)
            continue
        store.cleaned(job_id)
        removed += 1
    return removed


def main() -> None:
    count = cleanup(AppConfig.from_env())
    print(f"Expired {count} generated job(s).")


if __name__ == "__main__":
    main()
