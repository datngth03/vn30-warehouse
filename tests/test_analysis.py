"""Run the queries in analysis/ on a few prices whose answers are easy to check."""

from datetime import date
from itertools import pairwise
from pathlib import Path

import pytest

ANALYSIS = Path(__file__).parents[1] / "analysis"
CLOSES = {
    # Falls from 120 to 60 over three sessions in a row, back above 120 at the end.
    "FPT": [100, 120, 90, 80, 60, 130],
    "VCB": [100, 110, 99, 105, 104, 110],
    # Split in two on the second day, then a fall of 10% that is never recovered.
    "HPG": [100, 50, 50, 45, 46, 49],
    "VNINDEX": [1000, 1010, 1020, 1030, 1040, 1144],
}
SPLIT = ("HPG", 1)
DAYS = [
    date(2025, 1, 2),
    date(2025, 1, 31),
    date(2025, 2, 3),
    date(2025, 2, 4),
    date(2025, 2, 28),
    date(2025, 3, 31),
]


@pytest.fixture
def run(conn):
    conn.execute(
        """DROP SCHEMA IF EXISTS warehouse CASCADE;
           CREATE SCHEMA warehouse;
           CREATE TABLE warehouse.fct_daily_price
               (symbol text, trading_date date, close numeric, daily_return numeric);
           CREATE TABLE warehouse.dim_symbol (symbol text, is_current boolean)"""
    )
    for symbol, closes in CLOSES.items():
        # Two versions of each symbol, as after a change of the VN30.
        conn.execute(
            "INSERT INTO warehouse.dim_symbol VALUES (%s, false), (%s, true)",
            (symbol, symbol),
        )
        returns = [None, *(b / a - 1 for a, b in pairwise(closes))]
        if symbol == SPLIT[0]:
            returns[SPLIT[1]] = None  # as the warehouse leaves it
        for row in zip(DAYS, closes, returns, strict=True):
            conn.execute(
                "INSERT INTO warehouse.fct_daily_price VALUES (%s, %s, %s, %s)",
                (symbol, *row),
            )
    yield lambda name: conn.execute((ANALYSIS / f"{name}.sql").read_text()).fetchall()
    conn.execute("DROP SCHEMA warehouse CASCADE")


def test_max_drawdown(run):
    assert run("max_drawdown") == [
        ("FPT", -50, date(2025, 2, 28), date(2025, 3, 31)),
        ("HPG", -10, date(2025, 2, 4), None),
        ("VCB", -10, date(2025, 2, 3), date(2025, 3, 31)),
    ]


def test_losing_streaks(run):
    assert run("losing_streaks") == [
        ("FPT", 3, date(2025, 2, 3), date(2025, 2, 28), -50),
        ("HPG", 1, date(2025, 2, 4), date(2025, 2, 4), -10),
        ("VCB", 1, date(2025, 2, 3), date(2025, 2, 3), -10),
    ]


def test_monthly_leaders(run):
    newest = run("monthly_leaders")[0]
    # FPT went from 60 to 130 in March while the index gained 10%.
    assert newest[:3] == (date(2025, 3, 1), 1, "FPT")
    assert [float(v) for v in newest[3:]] == [116.7, 106.7]


def test_fast_query_returns_the_same_rows(run):
    assert run("latest_price_fast") == run("latest_price_slow")
    assert len(run("latest_price_fast")) == 4
