from datetime import date

import pandas as pd

from vn30.lake import COLUMNS
from vn30.load import load_batch
from vn30.quality import run_checks
from vn30.sources import demo

START, END = date(2025, 1, 2), date(2025, 6, 30)


def test_every_planted_defect_is_found_and_nothing_else(conn):
    load_batch(conn, "demo_a", "b", demo.fetch_a(START, END))
    run_checks(conn)
    found = conn.execute(
        "SELECT rule, symbol, trading_date FROM quality.issue"
    ).fetchall()
    assert set(found) == {
        ("duplicate_key", *demo.DUPLICATE),
        ("inconsistent_ohlc", *demo.HIGH_BELOW_LOW),
        ("non_positive_price", *demo.ZERO_CLOSE),
        ("inconsistent_ohlc", *demo.ZERO_CLOSE),  # 0 is also below the low
        ("negative_volume", *demo.NEGATIVE_VOLUME),
        ("missing_close", *demo.MISSING_CLOSE),
        ("missing_session", *demo.MISSING_SESSION),
        ("price_limit_breach", *demo.EX_RIGHTS),
    }


def test_clean_feed_has_no_issues(conn):
    load_batch(conn, "demo_b", "b", demo.fetch_b(START, date(2025, 3, 11)))
    assert sum(run_checks(conn).values()) == 0


def test_running_twice_gives_the_same_result(conn):
    load_batch(conn, "demo_a", "b", demo.fetch_a(START, END))
    assert run_checks(conn) == run_checks(conn)


def test_repeated_index_rows_are_not_sessions(conn):
    """Seen in the real feed: HOSE was closed on 27 to 29 May 2008."""
    index = [420.51, 420.51, 420.51, 420.51, 1_486_410]
    stock = [50_000, 50_000, 50_000, 50_000, 1_000]
    rows = [
        ["VNINDEX", date(2008, 5, 26), *index],
        ["VNINDEX", date(2008, 5, 27), *index],
        ["VNINDEX", date(2008, 5, 28), *index],
        ["VNINDEX", date(2008, 5, 30), 415.0, 416.0, 414.0, 415.5, 2_000_000],
        ["FPT", date(2008, 5, 26), *stock],
        ["FPT", date(2008, 5, 30), *stock],  # the same numbers can happen to a stock
    ]
    load_batch(conn, "demo_a", "b", pd.DataFrame(rows, columns=COLUMNS))
    run_checks(conn)
    found = conn.execute("SELECT rule, trading_date FROM quality.issue ORDER BY 2")
    assert found.fetchall() == [
        ("repeated_index", date(2008, 5, 27)),
        ("repeated_index", date(2008, 5, 28)),
    ]


def test_price_limit_of_the_exchange_a_stock_was_on(conn):
    """BSR traded on UPCOM, where the limit is 15%, until 17 January 2025."""
    closes = {
        date(2025, 1, 13): 20_000,
        date(2025, 1, 14): 22_400,  # +12%, fine on UPCOM
        date(2025, 1, 15): 26_000,  # +16%, too much there as well
        date(2025, 1, 20): 26_000,
        date(2025, 1, 21): 29_120,  # +12%, too much on HOSE
    }
    rows = [["BSR", day, None, None, None, close, 1] for day, close in closes.items()]
    load_batch(conn, "demo_a", "b", pd.DataFrame(rows, columns=COLUMNS))
    run_checks(conn)
    found = conn.execute("SELECT rule, trading_date FROM quality.issue ORDER BY 2")
    assert found.fetchall() == [
        ("price_limit_breach", date(2025, 1, 15)),
        ("price_limit_breach", date(2025, 1, 21)),
    ]
