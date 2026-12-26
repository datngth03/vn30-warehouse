"""Load both demo feeds, build the warehouse with dbt and check the verdicts."""

import shutil
import subprocess
from datetime import date
from pathlib import Path

import pytest

from vn30.load import load_batch
from vn30.quality import run_checks
from vn30.sources import demo

DBT_DIR = Path(__file__).parents[1] / "dbt"
START, END = date(2025, 1, 2), date(2025, 6, 30)


@pytest.fixture
def warehouse(conn, monkeypatch, tmp_path):
    if shutil.which("dbt") is None:
        pytest.skip("dbt is not installed")
    load_batch(conn, "demo_a", "a", demo.fetch_a(START, END))
    load_batch(conn, "demo_b", "b", demo.fetch_b(START, END))
    run_checks(conn)
    monkeypatch.setenv("POSTGRES_DB", conn.info.dbname)
    monkeypatch.setenv("VN30_PRIMARY_SOURCE", "demo_a")
    monkeypatch.setenv("VN30_SECONDARY_SOURCE", "demo_b")
    command = ["dbt", "build", "--project-dir", DBT_DIR, "--profiles-dir", DBT_DIR]
    command += ["--target-path", tmp_path / "target", "--log-path", tmp_path / "logs"]
    done = subprocess.run(command, check=False, capture_output=True, text=True)
    assert done.returncode == 0, done.stdout
    return conn


def keys_with_status(conn, status):
    query = """SELECT symbol, trading_date FROM warehouse.fct_reconciliation
               WHERE status = %s"""
    return set(conn.execute(query, (status,)).fetchall())


def test_reconciliation_and_fact(warehouse):
    assert keys_with_status(warehouse, "mismatch") == {demo.SOURCE_MISMATCH}
    held_back = {
        demo.HIGH_BELOW_LOW,
        demo.ZERO_CLOSE,
        demo.NEGATIVE_VOLUME,
        demo.MISSING_CLOSE,
        demo.MISSING_SESSION,
    }
    assert keys_with_status(warehouse, "only_in_secondary") == held_back

    # Before the ex-rights date the feeds differ by a steady 25%.
    symbol, ex_date = demo.EX_RIGHTS
    before = {(symbol, d) for d in demo.sessions().date if START <= d < ex_date}
    assert keys_with_status(warehouse, "adjusted_level") == before

    # The second source fills exactly the sessions the first one lost.
    filled = warehouse.execute(
        """SELECT symbol, trading_date FROM warehouse.fct_daily_price
           WHERE price_source = 'demo_b'"""
    ).fetchall()
    assert set(filled) == held_back


def test_moving_average_waits_for_20_sessions(warehouse):
    rows = warehouse.execute(
        """SELECT ma20, avg(close) OVER (ORDER BY trading_date ROWS 19 PRECEDING)
           FROM warehouse.fct_daily_price WHERE symbol = 'DEMO09'
           ORDER BY trading_date"""
    ).fetchall()
    assert all(ma20 is None for ma20, _ in rows[:19])
    assert all(ma20 == expected for ma20, expected in rows[19:])
