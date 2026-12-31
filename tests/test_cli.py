import subprocess
from concurrent.futures import ThreadPoolExecutor
from datetime import date

import pytest

from vn30 import cli, runlog, warehouse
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


def test_a_run_that_failed_half_way_can_be_repeated(
    conn, build, scratch_dsn, monkeypatch, tmp_path, capsys
):
    monkeypatch.setattr(cli.config, "database_dsn", lambda: scratch_dsn)
    monkeypatch.setattr(cli.config, "LAKE_DIR", tmp_path)
    monkeypatch.setattr(runlog, "run_id", lambda: name)
    prices = "SELECT * FROM staging.daily_price ORDER BY source, symbol, trading_date"
    facts = (
        "SELECT f.* FROM warehouse.fct_daily_price AS f ORDER BY symbol, trading_date"
    )

    name = "good run"
    cli.run(START, date(2025, 3, 3))
    before = conn.execute(facts).fetchall()

    name = "bad run"
    with monkeypatch.context() as broken:
        broken.setattr(warehouse.subprocess, "run", failing_dbt)
        with pytest.raises(subprocess.CalledProcessError):
            cli.run(START, END)
    loaded = conn.execute(prices).fetchall()
    assert conn.execute(facts).fetchall() == before  # still there for the readers
    capsys.readouterr()
    cli.status()
    runs = capsys.readouterr().out.split("Last 10 runs")[1].splitlines()[1:3]
    assert "failed" in runs[0] and runs[0].endswith("bad run  transform")
    assert "success" in runs[1] and runs[1].endswith("good run")

    name = "repeated run"
    cli.run(START, END)
    assert conn.execute(prices).fetchall() == loaded  # nothing twice, nothing rewritten
    repeated = conn.execute(facts).fetchall()
    assert len(repeated) > len(before)
    build(full_refresh=True)
    assert conn.execute(facts).fetchall() == repeated


def failing_dbt(command, check):
    raise subprocess.CalledProcessError(1, command)


def test_a_retry_that_worked_does_not_make_the_run_a_failure(
    conn, scratch_dsn, monkeypatch, capsys
):
    monkeypatch.setattr(cli.config, "database_dsn", lambda: scratch_dsn)
    monkeypatch.setattr(runlog, "run_id", lambda: "one run")
    with pytest.raises(OSError), runlog.step("extract", "demo_a"):
        raise OSError("no connection")
    with runlog.step("extract", "demo_a"):
        pass
    cli.status()
    line = capsys.readouterr().out.split("Last 10 runs")[1].splitlines()[1]
    assert "success" in line and "1 failed attempt(s)" in line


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
