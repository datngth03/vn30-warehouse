"""Command line entry point: vn30 <command>. Airflow calls the same commands."""

import argparse
import logging
import os
import sys
import time
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from datetime import date, timedelta
from pathlib import Path

import psycopg

from vn30 import config
from vn30.lake import batch_path, newest_batch, read_batch, write_batch
from vn30.load import load_batch
from vn30.monitor import run_monitoring
from vn30.quality import run_checks
from vn30.runlog import log, step
from vn30.sources import SOURCES
from vn30.warehouse import build

REPORT = {
    "Rows in staging": "SELECT source, count(*) FROM staging.daily_price GROUP BY 1 ORDER BY 1",
    "Quality issues": """SELECT source || ' / ' || severity || ' / ' || rule, count(*)
                         FROM quality.issue GROUP BY 1 ORDER BY 1""",
    "Rows in warehouse": "SELECT 'fct_daily_price', count(*) FROM warehouse.fct_daily_price",
    "Reconciliation": """SELECT status, count(*) FROM warehouse.fct_reconciliation
                         GROUP BY 1 ORDER BY 2 DESC""",
}


# Read a week again each time, so late files and corrections are picked up.
LOOKBACK = timedelta(days=6)

# Airflow retries add rows, so only the last attempt of a step decides.
RUNS = """
WITH attempts AS (
    SELECT *, row_number() OVER (
        PARTITION BY run_id, step, source ORDER BY id DESC) = 1 AS is_last
    FROM ops.step_run
)
SELECT run_id, min(started_at),
       extract(epoch FROM max(finished_at) - min(started_at)),
       CASE WHEN bool_or(is_last AND status = 'failed') THEN 'failed'
            WHEN bool_or(is_last AND status = 'running') THEN 'running'
            ELSE 'success' END,
       string_agg(concat_ws(' ', step, source), ', ' ORDER BY id)
           FILTER (WHERE is_last AND status = 'failed'),
       count(*) FILTER (WHERE status = 'failed')
FROM attempts GROUP BY run_id ORDER BY max(id) DESC LIMIT 10
"""

WRITER_LOCK = 3030  # any fixed number, shared by every step that writes


@contextmanager
def only_writer() -> Iterator[psycopg.Connection]:
    """Wait until no other run is writing, then hold the lock while working.

    A backfill can overlap the scheduled run. Without the lock, both would
    rebuild the same tables at the same time and one would fail.
    """
    with psycopg.connect(config.database_dsn(), autocommit=True) as conn:
        conn.execute("SELECT pg_advisory_lock(%s)", (WRITER_LOCK,))
        yield conn  # closing the connection releases the lock


def init_db() -> None:
    """Create missing tables. Safe on a new or an existing database."""
    with only_writer() as conn:
        for path in sorted(config.SQL_DIR.glob("*.sql")):
            if not path.name.startswith("000"):  # creates databases, once only
                conn.execute(path.read_text(encoding="utf-8"))


def catch_up_from(source: str, end: date) -> date:
    """A week back from the newest session we have, so a long stop leaves no gap."""
    with psycopg.connect(config.database_dsn()) as conn:
        (newest,) = conn.execute(
            """SELECT max(trading_date) FROM staging.daily_price
               WHERE source = %s AND trading_date <= %s""",
            (source, end),
        ).fetchone()
    return (newest or end) - LOOKBACK


def extract(source: str, start: date | None, end: date) -> None:
    with step("extract", source) as current:
        if start is None:
            start = catch_up_from(source, end)
            log.info("reading %s from %s to %s", source, start, end)
        df = SOURCES[source](start, end)
        path = write_batch(df, source, start, end)
        current.row_count = len(df)
        log.info("saved %s", path)


def load(source: str, start: date | None, end: date) -> None:
    with step("load", source) as current, only_writer() as conn:
        # Without a start, take what extract wrote. Working the start out again would
        # name another file once the newest session has moved.
        path = batch_path(source, start, end) if start else newest_batch(source, end)
        result = load_batch(conn, source, path.name, read_batch(path))
        current.row_count = result.inserted + result.updated
        log.info("%s", result)


def quality() -> None:
    with step("quality") as current, only_writer() as conn:
        counts = run_checks(conn)
        current.row_count = sum(counts.values())
        log.info("issues %s", counts)


def transform(full_refresh: bool = False) -> None:
    with step("transform") as current, only_writer() as conn:
        mode = build(conn, full_refresh)
        query = "SELECT count(*) FROM warehouse.fct_daily_price"
        current.row_count = conn.execute(query).fetchone()[0]
        log.info("warehouse build mode=%s", mode)


def monitor(as_of: date) -> None:
    """Check the primary source. Exits with an error so that Airflow notices."""
    source = config.configured_sources()[0]
    with step("monitor", source), psycopg.connect(config.database_dsn()) as conn:
        results = run_monitoring(conn, source, as_of)
        conn.commit()  # keep the findings even though the step may now fail
        for result in results:
            level = logging.INFO if result.passed else logging.ERROR
            log.log(
                level,
                "check=%s passed=%s %s",
                result.name,
                result.passed,
                result.detail,
            )
        failed = [f"{r.name}: {r.detail}" for r in results if not r.passed]
        if failed:
            sys.exit("Monitoring failed. " + "; ".join(failed))


def print_counts(title: str, rows: Iterable[tuple[str, int]]) -> None:
    print(f"\n{title}")
    for label, count in rows:
        print(f"  {label:<45}{count:>10,}")


def report() -> None:
    with psycopg.connect(config.database_dsn()) as conn:
        for title, query in REPORT.items():
            print_counts(title, conn.execute(query))


def status() -> None:
    """Answer: did it run, when, for how long, and is the data up to date?"""
    with psycopg.connect(config.database_dsn()) as conn:
        print("Last run of each step")
        for row in conn.execute(
            """SELECT DISTINCT ON (step, source) started_at, step, source, status,
                      seconds, row_count, error
               FROM ops.step_run ORDER BY step, source, id DESC"""
        ):
            started, name, source, state, seconds, count, error = row
            print(
                f"  {started:%Y-%m-%d %H:%M} {name:<10}{source or '':<10}{state:<9}"
                f"{seconds or 0:>7} s {count if count is not None else '-':>8} rows  {error or ''}"
            )
        print("\nLast 10 runs")
        for run_name, started, seconds, state, failed_steps, failures in conn.execute(
            RUNS
        ):
            print(
                f"  {started:%Y-%m-%d %H:%M} {state:<9}{seconds or 0:>7.1f} s "
                f"{failures:>2} failed attempt(s)  {run_name}  {failed_steps or ''}".rstrip()
            )
        print("\nLast result of each check")
        for name, source, passed, detail in conn.execute(
            """SELECT DISTINCT ON (check_name, source) check_name, source, passed, detail
               FROM ops.check_result ORDER BY check_name, source, id DESC"""
        ):
            print(f"  {name:<10}{source:<10}{'ok' if passed else 'FAILED':<8}{detail}")


def run(start: date, end: date) -> None:
    began = time.perf_counter()
    init_db()
    for source in config.configured_sources():
        extract(source, start, end)
        load(source, start, end)
    quality()
    transform()
    report()
    print(f"\nFinished in {time.perf_counter() - began:.1f} s")
    monitor(end)


def query(path: Path, explain: bool) -> None:
    """Run a file from analysis/, or show its real execution plan."""
    sql = path.read_text(encoding="utf-8")
    with psycopg.connect(config.database_dsn()) as conn:
        conn.read_only = True
        if explain:
            for (line,) in conn.execute(f"EXPLAIN (ANALYZE, BUFFERS) {sql}"):
                print(line)
            return
        rows = conn.execute(sql)
        header = [column.name for column in rows.description]
        table = [header, *([str(v) if v is not None else "" for v in r] for r in rows)]
    widths = [max(map(len, column)) for column in zip(*table, strict=True)]
    for row in table:
        print("  ".join(v.ljust(w) for v, w in zip(row, widths, strict=True)).rstrip())


def profile(path: Path) -> None:
    from vn30.profile import print_profile

    print_profile(path)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    dates = argparse.ArgumentParser(add_help=False)
    yesterday = date.today() - timedelta(days=1)
    dates.add_argument("--to", dest="end", type=date.fromisoformat, default=yesterday)
    from_date = {"dest": "start", "type": date.fromisoformat}
    one_source = argparse.ArgumentParser(add_help=False, parents=[dates])
    one_source.add_argument("--source", choices=sorted(SOURCES), required=True)
    one_source.add_argument(
        "--from", **from_date, help="default: a week before the newest session loaded"
    )

    parser = argparse.ArgumentParser(prog="vn30", description="VN30 data pipeline")
    commands = parser.add_subparsers(dest="command", required=True)
    run_parser = commands.add_parser(
        "run", parents=[dates], help="run every step for both sources"
    )
    run_parser.add_argument("--from", **from_date, required=True)
    commands.add_parser("extract", parents=[one_source], help="source -> data lake")
    commands.add_parser("load", parents=[one_source], help="data lake -> staging")
    commands.add_parser("quality", help="check staging and record issues")
    transform_parser = commands.add_parser(
        "transform", help="build the warehouse with dbt"
    )
    transform_parser.add_argument(
        "--full-refresh",
        action="store_true",
        help="rebuild every row, not only changes",
    )
    monitor_parser = commands.add_parser("monitor", help="check freshness and volume")
    monitor_parser.add_argument("--as-of", type=date.fromisoformat, default=yesterday)
    commands.add_parser("init-db", help="create missing tables, also after an upgrade")
    commands.add_parser("status", help="show the last run of each step and check")
    commands.add_parser("report", help="print row and issue counts")
    query_parser = commands.add_parser("query", help="run a SQL file from analysis/")
    query_parser.add_argument("path", type=Path)
    query_parser.add_argument(
        "--explain", action="store_true", help="show the plan and the time instead"
    )
    commands.add_parser("profile", help="describe a raw file").add_argument(
        "path", type=Path
    )

    args = parser.parse_args(argv)
    if getattr(args, "start", None) and args.start > args.end:
        parser.error("--from must not be after --to")
    return args


def main() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(message)s",
    )
    args = vars(parse_args())
    command = args.pop("command")
    handlers = {
        "run": run,
        "extract": extract,
        "load": load,
        "quality": quality,
        "transform": transform,
        "monitor": monitor,
        "init-db": init_db,
        "report": report,
        "status": status,
        "query": query,
        "profile": profile,
    }
    handlers[command](**args)


if __name__ == "__main__":
    main()
