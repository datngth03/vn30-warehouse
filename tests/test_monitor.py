import csv
from datetime import date
from pathlib import Path

import pytest

from vn30 import cli, runlog
from vn30.load import load_batch
from vn30.monitor import check_freshness, check_volume, run_monitoring
from vn30.quality import run_checks
from vn30.sources import demo

START, FRIDAY = date(2025, 5, 1), date(2025, 6, 27)
BASKET = Path(__file__).parents[1] / "dbt" / "seeds" / "basket_changes.csv"


@pytest.fixture
def feed(conn):
    load_batch(conn, "demo_b", "b", demo.fetch_b(START, FRIDAY))
    return conn


@pytest.mark.parametrize(
    ("as_of", "passed"),
    [
        (date(2025, 6, 27), True),
        (date(2025, 7, 1), True),  # the Tuesday after
        (date(2025, 7, 2), False),
        (date(2025, 4, 1), False),  # before any data
    ],
)
def test_freshness(feed, as_of, passed):
    assert check_freshness(feed, "demo_b", as_of).passed is passed


def test_volume_notices_missing_stocks(feed):
    assert check_volume(feed, "demo_b", FRIDAY).passed
    feed.execute(
        "DELETE FROM staging.daily_price WHERE trading_date = %s AND symbol < 'DEMO04'",
        (FRIDAY,),
    )
    assert not check_volume(feed, "demo_b", FRIDAY).passed


def test_volume_ignores_rows_with_errors(feed):
    feed.execute(
        "UPDATE staging.daily_price SET close = NULL WHERE trading_date = %s", (FRIDAY,)
    )
    run_checks(feed)
    assert not check_volume(feed, "demo_b", FRIDAY).passed


def test_first_session_has_nothing_to_compare_with(feed):
    assert check_volume(feed, "demo_b", START).passed


def test_results_are_stored(feed):
    run_monitoring(feed, "demo_b", FRIDAY)
    stored = feed.execute("SELECT check_name, passed FROM ops.check_result").fetchall()
    assert stored == [("freshness", True), ("volume", True)]


def test_failed_monitoring_is_recorded_and_exits_with_an_error(
    feed, scratch_dsn, monkeypatch
):
    monkeypatch.setattr(cli.config, "database_dsn", lambda: scratch_dsn)
    monkeypatch.setenv("VN30_PRIMARY_SOURCE", "demo_b")
    with pytest.raises(SystemExit, match="freshness"):
        cli.monitor(date(2025, 8, 1))
    assert feed.execute("SELECT status FROM ops.step_run").fetchall() == [("failed",)]
    failed = "SELECT check_name FROM ops.check_result WHERE NOT passed"
    assert feed.execute(failed).fetchall() == [("freshness",)]


def test_step_records_success_and_failure(conn, scratch_dsn, monkeypatch):
    monkeypatch.setattr(runlog.config, "database_dsn", lambda: scratch_dsn)
    with runlog.step("extract", "demo_a") as current:
        current.row_count = 5
    with pytest.raises(ValueError), runlog.step("load"):
        raise ValueError("broken file")
    query = (
        "SELECT step, source, status, row_count, error FROM ops.step_run ORDER BY id"
    )
    assert conn.execute(query).fetchall() == [
        ("extract", "demo_a", "success", 5, None),
        ("load", None, "failed", None, "ValueError: broken file"),
    ]


def test_basket_history_always_has_30_stocks():
    with BASKET.open(encoding="utf-8") as file:
        changes = [row for row in csv.DictReader(file) if row["basket"] == "VN30"]
    members: set[str] = set()
    for day in sorted({row["effective_date"] for row in changes}):
        today = [row for row in changes if row["effective_date"] == day]
        joined = {row["symbol"] for row in today if row["action"] == "add"}
        left = {row["symbol"] for row in today if row["action"] == "remove"}
        assert left <= members and not joined & members, day
        members = members - left | joined
        assert len(members) == 30, day
    # The basket HOSE announced for 2026-08-03.
    assert " ".join(sorted(members)) == (
        "ACB BID BSR CTG FPT GAS GVR HDB HPG LPB MBB MCH MSN MWG SAB SHB SSB SSI STB "
        "TCB TCX VCB VHM VIB VIC VJC VNM VPB VPL VRE"
    )
