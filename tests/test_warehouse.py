"""Load both demo feeds, build the warehouse with dbt and check the verdicts."""

from datetime import date

import pytest

from vn30.load import load_batch
from vn30.quality import run_checks
from vn30.sources import demo

START, END = date(2025, 1, 2), date(2025, 6, 30)


@pytest.fixture
def warehouse(conn, build):
    load_batch(conn, "demo_a", "a", demo.fetch_a(START, END))
    load_batch(conn, "demo_b", "b", demo.fetch_b(START, END))
    run_checks(conn)
    build()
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


def test_price_moves_beyond_the_limit_are_not_returns(warehouse):
    symbol, ex_date = demo.EX_RIGHTS
    rows = warehouse.execute(
        """SELECT trading_date, daily_return, volatility_20d
           FROM warehouse.fct_daily_price WHERE symbol = %s AND trading_date >= %s
           ORDER BY trading_date LIMIT 2""",
        (symbol, ex_date),
    ).fetchall()
    assert rows[0][:2] == (ex_date, None)
    assert rows[1][1] is not None
    # Counted as a loss, the 20% fall would push this above 4%.
    assert all(volatility < 0.03 for _, _, volatility in rows)


def test_a_filled_session_is_counted_once(warehouse):
    """Multiplied up, the returns must lead from the first close to the last one."""
    rows = warehouse.execute(
        """SELECT symbol, exp(sum(ln(1 + daily_return::float8))),
                  (array_agg(close ORDER BY trading_date DESC))[1]
                      / (array_agg(close ORDER BY trading_date))[1]
           FROM warehouse.fct_daily_price WHERE symbol <> %s GROUP BY symbol""",
        (demo.EX_RIGHTS[0],),  # its split has no return
    ).fetchall()
    assert len(rows) == 10
    for symbol, compounded, actual in rows:
        assert compounded == pytest.approx(float(actual), rel=1e-6), symbol


def test_a_return_must_start_at_the_session_before(conn, build):
    """The second source fills a session, but has no row for the one after it."""
    symbol, filled = demo.HIGH_BELOW_LOW
    after = date(2025, 3, 5)
    second = demo.fetch_b(START, END)
    second = second[(second["symbol"] != symbol) | (second["trading_date"] != after)]
    load_batch(conn, "demo_a", "a", demo.fetch_a(START, END))
    load_batch(conn, "demo_b", "b", second)
    run_checks(conn)
    build()
    rows = conn.execute(
        """SELECT trading_date, price_source, daily_return IS NOT NULL
           FROM warehouse.fct_daily_price WHERE symbol = %s AND trading_date >= %s
           ORDER BY trading_date LIMIT 3""",
        (symbol, filled),
    ).fetchall()
    assert rows == [
        (filled, "demo_b", True),
        (after, "demo_a", False),
        (date(2025, 3, 6), "demo_a", True),
    ]


def test_a_wrong_index_price_does_not_close_the_market(conn, build):
    df = demo.fetch_a(START, END)
    day = date(2025, 3, 14)
    df.loc[(df["symbol"] == "VNINDEX") & (df["trading_date"] == day), "close"] = 0
    load_batch(conn, "demo_a", "a", df)
    run_checks(conn)
    build()
    is_open = conn.execute(
        "SELECT is_trading_session FROM warehouse.dim_date WHERE calendar_date = %s",
        (day,),
    ).fetchone()[0]
    assert is_open


def test_a_copied_index_row_closes_the_market_only_without_stocks(conn, build):
    """Both seen in the real feed: 27 March 2009 and 27 to 29 May 2008."""
    df = demo.fetch_a(START, END)
    prices = ["open", "high", "low", "close", "volume"]
    index = df[df["symbol"] == "VNINDEX"].sort_values("trading_date").index
    traded, closed = df.loc[index[[30, 40]], "trading_date"]
    # The demo index has a close only. Real rows are complete.
    for name in ["open", "high", "low"]:
        df.loc[index, name] = df.loc[index, "close"]
    df.loc[index, "volume"] = range(1_000, 1_000 + len(index))
    for n in (30, 40):
        df.loc[index[n], prices] = df.loc[index[n - 1], prices]
    df = df[(df["symbol"] == "VNINDEX") | (df["trading_date"] != closed)]
    load_batch(conn, "demo_a", "a", df)
    run_checks(conn)
    build()
    is_open = dict(
        conn.execute(
            "SELECT calendar_date, is_trading_session FROM warehouse.dim_date"
        ).fetchall()
    )
    assert is_open[traded]
    assert not is_open[closed]
