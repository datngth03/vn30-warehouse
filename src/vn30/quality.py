"""Data quality rules. Each rule is a query that returns the rows breaking it."""

from dataclasses import dataclass
from datetime import date

import psycopg

from vn30.config import INDEX_SYMBOL

# HOSE limits a stock's daily move to 7% of its reference price. The extra 0.1
# point allows for rounding.
PRICE_LIMIT = 0.071
# Stocks that came from another exchange: the limit there and the first day on HOSE.
EARLIER_LIMITS = {
    "BSR": (0.151, date(2025, 1, 17)),  # UPCOM
    "GVR": (0.151, date(2020, 3, 17)),  # UPCOM
    "SSI": (0.101, date(2007, 10, 29)),  # Hanoi
}


@dataclass(frozen=True)
class Rule:
    name: str
    severity: str
    query: str  # must return source, symbol, trading_date, detail


# Errors run first: warnings compare each row with its last *valid* neighbour.
RULES = [
    Rule(
        "missing_close",
        "error",
        """SELECT source, symbol, trading_date, 'close is empty'
           FROM staging.daily_price WHERE close IS NULL""",
    ),
    Rule(
        "non_positive_price",
        "error",
        """SELECT source, symbol, trading_date,
                  format('open %%s, high %%s, low %%s, close %%s',
                         trim_scale(open), trim_scale(high),
                         trim_scale(low), trim_scale(close))
           FROM staging.daily_price
           WHERE least(open, high, low, close) <= 0""",
    ),
    Rule(
        "inconsistent_ohlc",
        "error",
        """SELECT source, symbol, trading_date,
                  format('open %%s, high %%s, low %%s, close %%s',
                         trim_scale(open), trim_scale(high),
                         trim_scale(low), trim_scale(close))
           FROM staging.daily_price
           WHERE high < greatest(open, low, close) OR low > least(open, high, close)""",
    ),
    Rule(
        "negative_volume",
        "error",
        """SELECT source, symbol, trading_date, format('volume %%s', volume)
           FROM staging.daily_price WHERE volume < 0""",
    ),
    Rule(
        # Some feeds repeat the last index row on days when HOSE could not open.
        # The same volume twice in a row is no coincidence for a whole market.
        "repeated_index",
        "error",
        """SELECT source, symbol, trading_date, 'copy of the session before'
           FROM (
               SELECT *, (open, high, low, close, volume) = lag(
                             (open, high, low, close, volume)
                         ) OVER (PARTITION BY source ORDER BY trading_date) AS is_copy
               FROM staging.daily_price WHERE symbol = %(index)s AND volume > 0
           ) AS i
           WHERE is_copy""",
    ),
    Rule(
        "price_limit_breach",
        "warning",
        """WITH valid AS (
               SELECT source, symbol, trading_date, close,
                      lag(close) OVER (
                          PARTITION BY source, symbol ORDER BY trading_date
                      ) AS previous_close
               FROM staging.daily_price AS p
               WHERE symbol <> %(index)s
                 AND NOT EXISTS (
                     SELECT 1 FROM quality.issue AS i
                     WHERE i.severity = 'error' AND i.source = p.source
                       AND i.symbol = p.symbol AND i.trading_date = p.trading_date
                 )
           )
           SELECT source, symbol, trading_date,
                  format('close moved %%s%%%% from %%s to %%s',
                         round((close / previous_close - 1) * 100, 1),
                         trim_scale(previous_close), trim_scale(close))
           FROM valid
           LEFT JOIN unnest(
               %(moved)s::text[], %(earlier_limits)s::numeric[], %(hose_from)s::date[]
           ) AS earlier (moved, price_limit, hose_from)
               ON symbol = moved AND trading_date < hose_from
           WHERE abs(close / previous_close - 1) > coalesce(price_limit, %(limit)s)""",
    ),
    Rule(
        # The index trades every session, so its dates are the market calendar.
        # That avoids false alarms on public holidays. A repeated row does
        # not count, unless stocks traded and only the index is wrong.
        "missing_session",
        "warning",
        """WITH span AS (
               SELECT source, symbol, min(trading_date) AS first, max(trading_date) AS last
               FROM staging.daily_price WHERE symbol <> %(index)s
               GROUP BY source, symbol
           )
           SELECT s.source, s.symbol, c.trading_date,
                  'market was open but there is no row'
           FROM span AS s
           JOIN staging.daily_price AS c
             ON c.source = s.source AND c.symbol = %(index)s
            AND c.trading_date BETWEEN s.first AND s.last
           LEFT JOIN staging.daily_price AS p
             ON p.source = s.source AND p.symbol = s.symbol
            AND p.trading_date = c.trading_date
           WHERE p.symbol IS NULL
             AND NOT EXISTS (
                 SELECT 1 FROM quality.issue AS i
                 WHERE i.rule = 'repeated_index' AND i.source = c.source
                   AND i.trading_date = c.trading_date
                   AND NOT EXISTS (
                       SELECT 1 FROM staging.daily_price AS stock
                       WHERE stock.source = i.source AND stock.symbol <> i.symbol
                         AND stock.trading_date = i.trading_date
                   )
             )""",
    ),
]

PARAMS = {
    "index": INDEX_SYMBOL,
    "limit": PRICE_LIMIT,
    "moved": list(EARLIER_LIMITS),
    "earlier_limits": [limit for limit, _ in EARLIER_LIMITS.values()],
    "hose_from": [day for _, day in EARLIER_LIMITS.values()],
}


def run_checks(conn: psycopg.Connection) -> dict[str, int]:
    """Re-check all of staging and bring quality.issue in line with the findings.

    An issue that is still there keeps its first detected_at. The warehouse
    build relies on that to notice new errors.
    """
    counts = {}
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """CREATE TEMP TABLE found (
                   source text, symbol text, trading_date date, detail text
               ) ON COMMIT DROP"""
        )
        for rule in RULES:
            cur.execute("TRUNCATE found")
            cur.execute(f"INSERT INTO found {rule.query}", PARAMS)
            counts[rule.name] = cur.rowcount
            cur.execute(
                """DELETE FROM quality.issue AS i
                   WHERE i.rule = %s AND NOT EXISTS (
                       SELECT 1 FROM found AS f
                       WHERE f.source = i.source AND f.symbol = i.symbol
                         AND f.trading_date = i.trading_date
                   )""",
                (rule.name,),
            )
            cur.execute(
                """INSERT INTO quality.issue
                       (source, symbol, trading_date, detail, rule, severity)
                   SELECT source, symbol, trading_date, detail, %s, %s FROM found
                   ON CONFLICT (source, symbol, trading_date, rule)
                   DO UPDATE SET detail = EXCLUDED.detail, severity = EXCLUDED.severity""",
                (rule.name, rule.severity),
            )
        # Duplicates are found while loading; staging cannot show them any more.
        cur.execute("SELECT count(*) FROM quality.issue WHERE rule = 'duplicate_key'")
        counts["duplicate_key"] = cur.fetchone()[0]
        cur.execute(
            "DELETE FROM quality.issue WHERE NOT rule = ANY(%s)", (list(counts),)
        )  # rules that no longer exist
    return counts
