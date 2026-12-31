"""Load a lake batch into staging. Loading the same batch twice changes nothing."""

from dataclasses import astuple, dataclass

import pandas as pd
import psycopg

from vn30.lake import COLUMNS
from vn30.runlog import run_id

KEY = ["symbol", "trading_date"]

# The last count reads the table as it was before the insert. It is counted, not
# worked out from the other numbers, so a row that gets lost breaks the total.
UPSERT = """
WITH written AS (
    INSERT INTO staging.daily_price AS t
        (source, symbol, trading_date, open, high, low, close, volume)
    SELECT %(source)s, symbol, trading_date, open, high, low, close, volume
    FROM incoming
    ON CONFLICT (source, symbol, trading_date) DO UPDATE
    SET open = EXCLUDED.open, high = EXCLUDED.high, low = EXCLUDED.low,
        close = EXCLUDED.close, volume = EXCLUDED.volume, loaded_at = now()
    WHERE (t.open, t.high, t.low, t.close, t.volume)
        IS DISTINCT FROM
          (EXCLUDED.open, EXCLUDED.high, EXCLUDED.low, EXCLUDED.close, EXCLUDED.volume)
    RETURNING (xmax = 0) AS is_insert  -- xmax is 0 only for brand new rows
)
SELECT count(*) FILTER (WHERE is_insert),
       count(*) FILTER (WHERE NOT is_insert),
       (SELECT count(*)
        FROM incoming AS n
        JOIN staging.daily_price AS t USING (symbol, trading_date)
        WHERE t.source = %(source)s
          AND (t.open, t.high, t.low, t.close, t.volume)
              IS NOT DISTINCT FROM (n.open, n.high, n.low, n.close, n.volume))
FROM written
"""


@dataclass(frozen=True)
class LoadResult:
    rows_read: int
    rejected: int  # no symbol or no date, so the row cannot be stored
    duplicates: int
    inserted: int
    updated: int
    unchanged: int


def _clean(value: object) -> object:
    """COPY needs None, not NaN or pd.NA, for a missing value."""
    return None if pd.isna(value) else value


def load_batch(
    conn: psycopg.Connection, source: str, batch: str, df: pd.DataFrame
) -> LoadResult:
    has_key = df[KEY].notna().all(axis=1)
    valid = df.loc[has_key, COLUMNS]
    is_duplicate = valid.duplicated(KEY, keep="last")
    unique = valid[~is_duplicate]

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """CREATE TEMP TABLE incoming (
                   symbol text, trading_date date, open numeric(18, 4),
                   high numeric(18, 4), low numeric(18, 4), close numeric(18, 4),
                   volume bigint
               ) ON COMMIT DROP"""
        )
        with cur.copy(f"COPY incoming ({', '.join(COLUMNS)}) FROM STDIN") as copy:
            for row in unique.astype({"volume": "Int64"}).itertuples(index=False):
                copy.write_row([_clean(v) for v in row])
        cur.execute(UPSERT, {"source": source})
        inserted, updated, unchanged = cur.fetchone()

        # Replace earlier duplicate reports for these keys with today's.
        cur.execute(
            """DELETE FROM quality.issue AS i USING incoming AS n
               WHERE i.rule = 'duplicate_key' AND i.source = %s
                 AND i.symbol = n.symbol AND i.trading_date = n.trading_date""",
            (source,),
        )
        repeated = valid[is_duplicate].groupby(KEY).size()
        cur.executemany(
            """INSERT INTO quality.issue
                   (source, symbol, trading_date, rule, severity, detail)
               VALUES (%s, %s, %s, 'duplicate_key', 'warning', %s)""",
            [
                (source, symbol, day, f"{extra} extra row(s), kept the last one")
                for (symbol, day), extra in repeated.items()
            ],
        )

        result = LoadResult(
            rows_read=len(df),
            rejected=int((~has_key).sum()),
            duplicates=int(is_duplicate.sum()),
            inserted=inserted,
            updated=updated,
            unchanged=unchanged,
        )
        cur.execute(
            """INSERT INTO quality.load_audit
                   (run_id, source, batch, rows_read, rejected, duplicates,
                    inserted, updated, unchanged)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)""",
            (run_id(), source, batch, *astuple(result)),
        )
        # Autovacuum has not seen the new rows yet. Without fresh statistics the
        # planner expects a small table and the next step can take a minute.
        cur.execute("ANALYZE staging.daily_price")
    return result
