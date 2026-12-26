"""Data quality rules. Each rule is a query that returns the rows breaking it."""

from dataclasses import dataclass

import psycopg

from vn30.config import INDEX_SYMBOL

# HOSE limits a stock's daily move to 7% of its reference price. The extra 0.1
# point allows for rounding in adjusted prices.
PRICE_LIMIT = 0.071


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
           WHERE abs(close / previous_close - 1) > %(limit)s""",
    ),
    Rule(
        # The index trades every session, so its dates are the market calendar.
        # That avoids false alarms on public holidays.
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
           WHERE p.symbol IS NULL""",
    ),
]


def run_checks(conn: psycopg.Connection) -> dict[str, int]:
    """Re-check all of staging and replace the previous findings."""
    params = {"index": INDEX_SYMBOL, "limit": PRICE_LIMIT}
    counts = {}
    with conn.transaction(), conn.cursor() as cur:
        # Duplicates are found while loading; staging cannot show them any more.
        cur.execute("DELETE FROM quality.issue WHERE rule <> 'duplicate_key'")
        for rule in RULES:
            cur.execute(
                f"""INSERT INTO quality.issue
                        (source, symbol, trading_date, detail, rule, severity)
                    SELECT found.*, %(rule)s, %(severity)s FROM ({rule.query}) AS found""",
                params | {"rule": rule.name, "severity": rule.severity},
            )
            counts[rule.name] = cur.rowcount
        cur.execute("SELECT count(*) FROM quality.issue WHERE rule = 'duplicate_key'")
        counts["duplicate_key"] = cur.fetchone()[0]
    return counts
