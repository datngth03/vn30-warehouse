from datetime import date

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
