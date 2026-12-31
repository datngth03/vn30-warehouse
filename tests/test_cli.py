from concurrent.futures import ThreadPoolExecutor
from datetime import date

import pytest

from vn30 import cli
from vn30.lake import newest_batch, write_batch
from vn30.sources import demo

START, END = date(2025, 2, 27), date(2025, 3, 5)


def test_overlapping_runs_wait_for_each_other(conn, scratch_dsn, monkeypatch, tmp_path):
    monkeypatch.setattr(cli.config, "database_dsn", lambda: scratch_dsn)
    monkeypatch.setattr(cli.config, "LAKE_DIR", tmp_path)
    write_batch(demo.fetch_a(START, END), "demo_a", START, END)

    def one_run(_):
        cli.load("demo_a", START, END)
        cli.quality()

    with ThreadPoolExecutor(4) as pool:
        list(pool.map(one_run, range(8)))
    assert conn.execute("SELECT count(*) FROM quality.load_audit").fetchone()[0] == 8
    duplicates = "SELECT count(*) FROM quality.issue WHERE rule = 'duplicate_key'"
    assert conn.execute(duplicates).fetchone()[0] == 1


def test_a_long_stop_leaves_no_gap(conn, scratch_dsn, monkeypatch, tmp_path):
    monkeypatch.setattr(cli.config, "database_dsn", lambda: scratch_dsn)
    monkeypatch.setattr(cli.config, "LAKE_DIR", tmp_path)

    def daily(end):
        cli.extract("demo_a", None, end)
        cli.load("demo_a", None, end)
        return newest_batch("demo_a", end).name

    # Nothing loaded yet: one week.
    assert daily(date(2025, 3, 5)) == "2025-02-27_2025-03-05.parquet"
    # Three weeks later: from a week before the newest session, Wednesday 5 March.
    assert daily(date(2025, 3, 26)) == "2025-02-27_2025-03-26.parquet"
    days = "SELECT count(DISTINCT trading_date) FROM staging.daily_price"
    expected = demo.fetch_a(START, date(2025, 3, 26))["trading_date"].nunique()
    assert conn.execute(days).fetchone()[0] == expected

    # The newest session has moved, but a repeated load still finds its batch.
    cli.load("demo_a", None, date(2025, 3, 26))
    last = "SELECT inserted, updated FROM quality.load_audit ORDER BY id DESC LIMIT 1"
    assert conn.execute(last).fetchone() == (0, 0)
    # An old day in the middle reads its own week only.
    assert daily(date(2025, 3, 12)) == "2025-03-06_2025-03-12.parquet"


def test_load_without_a_batch_says_what_to_do(conn, scratch_dsn, monkeypatch, tmp_path):
    monkeypatch.setattr(cli.config, "database_dsn", lambda: scratch_dsn)
    monkeypatch.setattr(cli.config, "LAKE_DIR", tmp_path)
    with pytest.raises(FileNotFoundError, match="Run extract first"):
        cli.load("demo_a", None, END)


def test_dates_in_the_wrong_order_are_refused(capsys):
    with pytest.raises(SystemExit):
        cli.parse_args(["run", "--from", "2025-02-01", "--to", "2025-01-01"])
    assert "--from must not be after --to" in capsys.readouterr().err
