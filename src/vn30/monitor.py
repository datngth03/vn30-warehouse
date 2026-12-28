"""Checks on the feed as a whole: is it recent, and is all of it there?

The quality rules look at rows that arrived. These checks catch the opposite
problem: rows that never came.
"""

import os
from dataclasses import dataclass
from datetime import date

import psycopg

from vn30.runlog import run_id

# Friday to Tuesday is 4 days. A longer public holiday sets this off once a day
# until trading resumes, which is better than missing a dead feed.
MAX_AGE_DAYS = int(os.getenv("VN30_MAX_AGE_DAYS", "4"))
MIN_SHARE_OF_USUAL = 0.8
USUAL_SESSIONS = 20

FRESHNESS = """
SELECT max(trading_date) FROM staging.daily_price
WHERE source = %(source)s AND trading_date <= %(as_of)s
"""

# Rows held back by an 'error' rule do not count: a feed full of empty prices
# is as bad as no feed.
VOLUME = """
WITH per_session AS (
    SELECT p.trading_date, count(*) FILTER (WHERE i.symbol IS NULL) AS valid_rows
    FROM staging.daily_price AS p
    LEFT JOIN (
        SELECT DISTINCT source, symbol, trading_date
        FROM quality.issue WHERE severity = 'error'
    ) AS i USING (source, symbol, trading_date)
    WHERE p.source = %(source)s AND p.trading_date <= %(as_of)s
    GROUP BY p.trading_date
    ORDER BY p.trading_date DESC
    LIMIT %(sessions)s + 1
),
newest AS (SELECT * FROM per_session ORDER BY trading_date DESC LIMIT 1)
SELECT newest.trading_date, newest.valid_rows,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY earlier.valid_rows)
FROM newest
JOIN per_session AS earlier ON earlier.trading_date < newest.trading_date
GROUP BY newest.trading_date, newest.valid_rows
"""


@dataclass(frozen=True)
class CheckResult:
    name: str
    passed: bool
    detail: str


def check_freshness(conn: psycopg.Connection, source: str, as_of: date) -> CheckResult:
    newest = conn.execute(FRESHNESS, {"source": source, "as_of": as_of}).fetchone()[0]
    if newest is None:
        return CheckResult("freshness", False, "no data at all")
    age = (as_of - newest).days
    detail = f"newest session {newest} is {age} day(s) old, limit {MAX_AGE_DAYS}"
    return CheckResult("freshness", age <= MAX_AGE_DAYS, detail)


def check_volume(conn: psycopg.Connection, source: str, as_of: date) -> CheckResult:
    params = {"source": source, "as_of": as_of, "sessions": USUAL_SESSIONS}
    row = conn.execute(VOLUME, params).fetchone()
    if row is None:
        return CheckResult("volume", True, "no earlier session to compare with")
    newest, valid_rows, usual = row
    detail = f"session {newest} has {valid_rows} valid rows, usually {usual:g}"
    return CheckResult("volume", valid_rows >= MIN_SHARE_OF_USUAL * usual, detail)


def run_monitoring(
    conn: psycopg.Connection, source: str, as_of: date
) -> list[CheckResult]:
    results = [check_freshness(conn, source, as_of), check_volume(conn, source, as_of)]
    with conn.cursor() as cur:
        cur.executemany(
            """INSERT INTO ops.check_result
                   (run_id, check_name, source, as_of, passed, detail)
               VALUES (%s, %s, %s, %s, %s, %s)""",
            [(run_id(), r.name, source, as_of, r.passed, r.detail) for r in results],
        )
    return results
