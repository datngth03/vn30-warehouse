"""Record every pipeline step in the log and in ops.step_run."""

import logging
import os
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from functools import cache

import psycopg

from vn30 import config

log = logging.getLogger("vn30")


@dataclass
class Step:
    row_count: int | None = None


@cache
def run_id() -> str:
    """Airflow names its runs; a run by hand is named after its start time."""
    manual = f"manual__{datetime.now().astimezone().isoformat(timespec='seconds')}"
    return os.getenv("AIRFLOW_CTX_DAG_RUN_ID") or manual


def _execute(query: str, params: tuple) -> tuple | None:
    # A connection of its own, so a failed step can still record its failure.
    with psycopg.connect(config.database_dsn()) as conn:
        cursor = conn.execute(query, params)
        return cursor.fetchone() if cursor.description else None


@contextmanager
def step(name: str, source: str | None = None) -> Iterator[Step]:
    label = f"step={name}" + (f" source={source}" if source else "")
    log.info("%s status=started run_id=%s", label, run_id())
    (row_id,) = _execute(
        "INSERT INTO ops.step_run (run_id, step, source) VALUES (%s, %s, %s) RETURNING id",
        (run_id(), name, source),
    )
    current = Step()
    status, error = "success", None
    try:
        yield current
    except BaseException as problem:
        status, error = "failed", f"{type(problem).__name__}: {problem}"[:2000]
        raise
    finally:
        (seconds,) = _execute(
            """UPDATE ops.step_run
               SET status = %s, error = %s, row_count = %s, finished_at = now()
               WHERE id = %s RETURNING seconds""",
            (status, error, current.row_count, row_id),
        )
        level = logging.INFO if status == "success" else logging.ERROR
        log.log(
            level,
            "%s status=%s rows=%s seconds=%s",
            label,
            status,
            current.row_count,
            seconds,
        )
