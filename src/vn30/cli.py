"""Command line entry point: vn30 <command>. Airflow calls the same commands."""

import argparse
import subprocess
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date, timedelta
from pathlib import Path

import psycopg

from vn30 import config
from vn30.lake import batch_path, read_batch, write_batch
from vn30.load import load_batch
from vn30.quality import run_checks
from vn30.sources import SOURCES

REPORT = {
    "Rows in staging": "SELECT source, count(*) FROM staging.daily_price GROUP BY 1 ORDER BY 1",
    "Quality issues": """SELECT source || ' / ' || severity || ' / ' || rule, count(*)
                         FROM quality.issue GROUP BY 1 ORDER BY 1""",
    "Rows in warehouse": "SELECT 'fct_daily_price', count(*) FROM warehouse.fct_daily_price",
    "Reconciliation": """SELECT status, count(*) FROM warehouse.fct_reconciliation
                         GROUP BY 1 ORDER BY 2 DESC""",
}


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


def extract(source: str, start: date, end: date) -> None:
    df = SOURCES[source](start, end)
    path = write_batch(df, source, start, end)
    print(f"extract {source}: {len(df):,} rows -> {path}")


def load(source: str, start: date, end: date) -> None:
    path = batch_path(source, start, end)
    with only_writer() as conn:
        print(f"load {source}: {load_batch(conn, source, path.name, read_batch(path))}")


def quality() -> None:
    with only_writer() as conn:
        print(f"quality: {run_checks(conn)}")


def transform() -> None:
    folder = str(config.DBT_DIR)
    command = ["dbt", "build", "--project-dir", folder, "--profiles-dir", folder]
    with only_writer():
        subprocess.run(command, check=True)


def report() -> None:
    with psycopg.connect(config.database_dsn()) as conn:
        for title, query in REPORT.items():
            print(f"\n{title}")
            for label, count in conn.execute(query):
                print(f"  {label:<45}{count:>10,}")


def run(start: date, end: date) -> None:
    began = time.perf_counter()
    for source in config.configured_sources():
        extract(source, start, end)
        load(source, start, end)
    quality()
    transform()
    report()
    print(f"\nFinished in {time.perf_counter() - began:.1f} s")


def profile(path: Path) -> None:
    from vn30.profile import print_profile

    print_profile(path)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    dates = argparse.ArgumentParser(add_help=False)
    yesterday = date.today() - timedelta(days=1)
    dates.add_argument("--from", dest="start", type=date.fromisoformat, required=True)
    dates.add_argument("--to", dest="end", type=date.fromisoformat, default=yesterday)
    one_source = argparse.ArgumentParser(add_help=False, parents=[dates])
    one_source.add_argument("--source", choices=sorted(SOURCES), required=True)

    parser = argparse.ArgumentParser(prog="vn30", description="VN30 data pipeline")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("run", parents=[dates], help="run every step for both sources")
    commands.add_parser("extract", parents=[one_source], help="source -> data lake")
    commands.add_parser("load", parents=[one_source], help="data lake -> staging")
    commands.add_parser("quality", help="check staging and record issues")
    commands.add_parser("transform", help="build and test the warehouse with dbt")
    commands.add_parser("report", help="print row and issue counts")
    commands.add_parser("profile", help="describe a raw file").add_argument(
        "path", type=Path
    )

    args = parser.parse_args(argv)
    if hasattr(args, "start") and args.start > args.end:
        parser.error("--from must not be after --to")
    return args


def main() -> None:
    args = vars(parse_args())
    command = args.pop("command")
    handlers = {
        "run": run,
        "extract": extract,
        "load": load,
        "quality": quality,
        "transform": transform,
        "report": report,
        "profile": profile,
    }
    handlers[command](**args)


if __name__ == "__main__":
    main()
