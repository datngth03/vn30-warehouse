from datetime import date

import pandas as pd
import pytest
from psycopg.errors import CheckViolation

from vn30.lake import COLUMNS
from vn30.load import LoadResult, load_batch

DAY = date(2025, 3, 3)


def prices(*rows):
    return pd.DataFrame(rows, columns=COLUMNS)


def test_loading_twice_changes_nothing(conn):
    df = prices(["FPT", DAY, 10, 12, 9, 11, 100], ["VCB", DAY, 10, 12, 9, 11, None])
    assert load_batch(conn, "s", "b", df) == LoadResult(2, 0, 0, 2, 0, 0)
    assert load_batch(conn, "s", "b", df) == LoadResult(2, 0, 0, 0, 0, 2)
    assert conn.execute("SELECT count(*) FROM staging.daily_price").fetchone()[0] == 2


def test_corrected_price_replaces_the_old_one(conn):
    load_batch(conn, "s", "b", prices(["FPT", DAY, 10, 12, 9, 11, 100]))
    result = load_batch(conn, "s", "b", prices(["FPT", DAY, 10, 12, 9, 10, 100]))
    assert result.updated == 1
    assert conn.execute("SELECT close FROM staging.daily_price").fetchone()[0] == 10


def test_duplicate_keeps_last_row_and_is_reported(conn):
    df = prices(["FPT", DAY, 10, 12, 9, 11, 100], ["FPT", DAY, 10, 12, 9, 10, 100])
    assert load_batch(conn, "s", "b", df) == LoadResult(2, 0, 1, 1, 0, 0)
    assert conn.execute("SELECT close FROM staging.daily_price").fetchone()[0] == 10
    assert conn.execute("SELECT rule FROM quality.issue").fetchall() == [
        ("duplicate_key",)
    ]
    # A corrected file without the duplicate clears the report.
    load_batch(conn, "s", "b", df.iloc[1:])
    assert conn.execute("SELECT count(*) FROM quality.issue").fetchone()[0] == 0


def test_row_without_a_date_is_counted_as_rejected(conn):
    df = prices(["FPT", None, 10, 12, 9, 11, 100], ["VCB", DAY, 10, 12, 9, 11, 100])
    assert load_batch(conn, "s", "b", df) == LoadResult(2, 1, 0, 1, 0, 0)


def test_a_lost_row_stops_the_load(conn):
    df = prices(["FPT", DAY, 10, 12, 9, 11, 100], ["VCB", DAY, 10, 12, 9, 11, 100])
    with conn.transaction(force_rollback=True):
        conn.execute(
            """CREATE FUNCTION pg_temp.lose_vcb() RETURNS trigger LANGUAGE plpgsql AS
               'BEGIN IF NEW.symbol = ''VCB'' THEN RETURN NULL; END IF; RETURN NEW; END';
               CREATE TRIGGER lose_vcb BEFORE INSERT ON staging.daily_price
               FOR EACH ROW EXECUTE FUNCTION pg_temp.lose_vcb()"""
        )
        with pytest.raises(CheckViolation, match="rows_accounted_for"):
            load_batch(conn, "s", "b", df)
    # The whole load is undone, so running it again starts clean.
    assert load_batch(conn, "s", "b", df).inserted == 2


def test_a_price_leads_to_the_run_that_wrote_it(conn, monkeypatch):
    for run, close in [("first", 11), ("second", 10)]:
        monkeypatch.setattr("vn30.load.run_id", lambda run=run: run)
        rows = [["FPT", DAY, 10, 12, 9, close, 100], ["VCB", DAY, 10, 12, 9, 11, 100]]
        load_batch(conn, "s", f"{run}.parquet", prices(*rows))
    found = conn.execute(
        """SELECT p.symbol, a.run_id, a.batch
           FROM staging.daily_price AS p
           JOIN quality.load_audit AS a USING (source, loaded_at) ORDER BY 1"""
    ).fetchall()
    # Only FPT changed in the second load.
    assert found == [
        ("FPT", "second", "second.parquet"),
        ("VCB", "first", "first.parquet"),
    ]


def test_empty_batch_loads(conn):
    assert load_batch(conn, "s", "b", prices()) == LoadResult(0, 0, 0, 0, 0, 0)


def test_new_rows_are_visible_to_the_query_planner(conn):
    # On a table without statistics the missing_session rule took 50 seconds.
    load_batch(conn, "s", "b", prices(["FPT", DAY, 10, 12, 9, 11, 100]))
    query = """SELECT count(*) FROM pg_stats
               WHERE schemaname = 'staging' AND tablename = 'daily_price'"""
    assert conn.execute(query).fetchone()[0] > 0
