from __future__ import annotations

import argparse
import logging
import os
import signal
import socket
import sqlite3
import threading
import time
import traceback

from nemo_app.config import AppConfig

from .cleanup import cleanup
from .handlers import run_job
from .store import LostClaim, create_job_store


def _keep_alive(store, job, done):
    while not done.wait(15):
        try:
            store.heartbeat(job)
        except LostClaim:
            return
        except sqlite3.Error:
            logging.exception("Worker heartbeat failed")


def work(*, once: bool = False, poll_seconds: float = 1.0) -> int:
    config = AppConfig.from_env()
    config.validate()
    store = create_job_store(config)
    worker_id = f"{socket.gethostname()}:{os.getpid()}"
    stopping = False
    next_recovery = 0.0
    next_cleanup = 0.0
    next_ping = 0.0

    def stop(_signum, _frame) -> None:
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    processed = 0
    while not stopping:
        monotonic_now = time.monotonic()
        if monotonic_now >= next_ping:
            store.heartbeat()
            next_ping = monotonic_now + 15
        if monotonic_now >= next_recovery:
            store.recover_stale_jobs(config.job_stale_seconds)
            next_recovery = monotonic_now + 60
        if monotonic_now >= next_cleanup:
            cleanup(config, store=store)
            next_cleanup = monotonic_now + 24 * 60 * 60
        job = store.claim_next(worker_id)
        if job is None:
            if once:
                break
            time.sleep(poll_seconds)
            continue
        done = threading.Event()
        thread = threading.Thread(target=_keep_alive, args=(store, job, done), daemon=True)
        thread.start()
        try:
            try:
                run_job(config, store, job)
            except LostClaim:
                raise
            except Exception as exc:
                store.fail(
                    job.id,
                    worker_id=job.worker_id,
                    error=f"{type(exc).__name__}: {exc}",
                    log_message=traceback.format_exc(),
                )
        except LostClaim:
            logging.warning("Discarded stale result for %s", job.id)
        finally:
            done.set()
            thread.join()
        processed += 1
        if once:
            break
    return processed


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true", help="Process at most one job")
    parser.add_argument("--poll-seconds", type=float, default=1.0)
    arguments = parser.parse_args()
    work(once=arguments.once, poll_seconds=arguments.poll_seconds)


if __name__ == "__main__":
    main()
