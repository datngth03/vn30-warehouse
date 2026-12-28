"""The warehouse after several partial builds must equal one built from scratch."""

from datetime import date, timedelta

from vn30.load import load_batch
from vn30.quality import run_checks
from vn30.sources import demo

START, MIDDLE, END = date(2025, 1, 2), date(2025, 5, 30), date(2025, 6, 30)


def load(conn, start, end):
    load_batch(conn, "demo_a", "a", demo.fetch_a(start, end))
    load_batch(conn, "demo_b", "b", demo.fetch_b(start, end))
    run_checks(conn)


def rows(conn, query):
    return conn.execute(query).fetchall()


def snapshot(conn):
    query = "SELECT t.* FROM warehouse.{} AS t ORDER BY symbol, trading_date, {}"
    return (
        rows(conn, query.format("fct_daily_price", "price_source")),
        rows(conn, query.format("int_price_metrics", "source")),
    )


def test_incremental_builds_equal_a_full_rebuild(conn, build):
    load(conn, START, MIDDLE)
    assert build() == "full"  # nothing was built before

    # New sessions, with a week read again as the daily run does.
    load(conn, MIDDLE - timedelta(days=6), END)
    assert build() == "incremental"

    # A price corrected late, in the middle of the history.
    change = """UPDATE staging.daily_price SET {}, loaded_at = clock_timestamp()
                WHERE symbol = %s AND trading_date = %s"""
    conn.execute(change.format("close = low"), ("DEMO09", date(2025, 4, 1)))
    # A price that was fine before and is broken now: its row must disappear.
    conn.execute(change.format("close = NULL"), ("DEMO10", date(2025, 4, 2)))
    run_checks(conn)
    written_by = """SELECT DISTINCT xmin::text FROM warehouse.fct_daily_price
                    WHERE symbol = 'DEMO01' ORDER BY 1"""
    before = rows(conn, written_by)
    assert build() == "incremental"
    assert rows(conn, written_by) == before  # unchanged symbols are not rewritten

    incremental = snapshot(conn)
    assert build(full_refresh=True) == "full"
    assert incremental == snapshot(conn)
    lost = """SELECT count(*) FROM warehouse.fct_daily_price
              WHERE symbol = 'DEMO10' AND trading_date = '2025-04-02'"""
    assert rows(conn, lost) == [(0,)]


def test_changing_the_sources_forces_a_full_rebuild(conn, build, monkeypatch):
    load(conn, START, date(2025, 2, 28))
    build()
    monkeypatch.setenv("VN30_PRIMARY_SOURCE", "demo_b")
    monkeypatch.setenv("VN30_SECONDARY_SOURCE", "")
    assert build() == "full"
    query = "SELECT DISTINCT price_source FROM warehouse.fct_daily_price"
    assert rows(conn, query) == [("demo_b",)]


def test_old_prices_keep_the_basket_of_their_time(conn, build):
    load(conn, date(2025, 7, 28), date(2025, 8, 8))
    build()
    # On 2025-08-04 DEMO10 replaced DEMO09.
    query = """SELECT DISTINCT f.trading_date >= '2025-08-04', d.in_vn30
               FROM warehouse.fct_daily_price AS f
               JOIN warehouse.dim_symbol AS d USING (symbol_key)
               WHERE f.symbol = '{}' ORDER BY 1"""
    assert rows(conn, query.format("DEMO09")) == [(False, True), (True, False)]
    assert rows(conn, query.format("DEMO10")) == [(False, False), (True, True)]
    assert rows(conn, "SELECT DISTINCT members FROM warehouse.rpt_market_daily") == [
        (9,)
    ]
    current = "SELECT count(*), count(DISTINCT symbol) FROM warehouse.dim_symbol WHERE is_current"
    assert rows(conn, current) == [(11, 11)]
