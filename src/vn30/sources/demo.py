"""Synthetic prices for running the pipeline without any key or download.

The symbols are invented (DEMO01 to DEMO10) so nobody mistakes them for real
stocks. Known defects are planted on fixed dates; the tests check that the
quality rules and the reconciliation find each one.
"""

from datetime import date
from functools import cache

import numpy as np
import pandas as pd

from vn30.config import INDEX_SYMBOL
from vn30.lake import COLUMNS

SYMBOLS = [f"DEMO{i:02d}" for i in range(1, 11)]
FIRST_DAY, LAST_DAY = "2024-01-01", "2027-12-31"
HOLIDAYS = [("2024-02-08", "2024-02-14"), ("2025-01-27", "2025-01-31")]

DUPLICATE = ("DEMO01", date(2025, 3, 3))
HIGH_BELOW_LOW = ("DEMO02", date(2025, 3, 4))
ZERO_CLOSE = ("DEMO03", date(2025, 3, 5))
NEGATIVE_VOLUME = ("DEMO04", date(2025, 3, 6))
MISSING_CLOSE = ("DEMO05", date(2025, 3, 7))
MISSING_SESSION = ("DEMO06", date(2025, 3, 10))
EX_RIGHTS = ("DEMO07", date(2025, 3, 11))  # price falls 20%, demo_b is adjusted
SOURCE_MISMATCH = ("DEMO08", date(2025, 3, 12))  # demo_b is 3% too high


def sessions() -> pd.DatetimeIndex:
    days = pd.bdate_range(FIRST_DAY, LAST_DAY)
    for first, last in HOLIDAYS:
        days = days[(days < first) | (days > last)]
    return days


@cache
def _clean_prices() -> pd.DataFrame:
    days = sessions()
    rng = np.random.default_rng(30)
    # Stay inside the +/-7% daily band of the HOSE exchange.
    returns = rng.normal(0.0004, 0.015, (len(days), len(SYMBOLS))).clip(-0.065, 0.065)
    start = np.linspace(20_000, 110_000, len(SYMBOLS))
    close = (start * np.cumprod(1 + returns, axis=0)).round(-1)

    frames = []
    for i, symbol in enumerate(SYMBOLS):
        c = close[:, i]
        o = np.concatenate([[start[i]], c[:-1]])
        spread = 1 + rng.uniform(0, 0.01, len(days))
        frames.append(
            pd.DataFrame(
                {
                    "symbol": symbol,
                    "trading_date": days.date,
                    "open": o,
                    "high": (np.maximum(o, c) * spread).round(-1),
                    "low": (np.minimum(o, c) / spread).round(-1),
                    "close": c,
                    "volume": rng.integers(500_000, 9_000_000, len(days)),
                }
            )
        )
    index_close = (1_200 * np.cumprod(1 + returns.mean(axis=1))).round(2)
    frames.append(
        pd.DataFrame(
            {
                "symbol": INDEX_SYMBOL,
                "trading_date": days.date,
                "open": np.nan,
                "high": np.nan,
                "low": np.nan,
                "close": index_close,
                "volume": None,
            }
        )
    )
    df = pd.concat([f.astype({"volume": "Int64"}) for f in frames], ignore_index=True)
    return df[COLUMNS]


def _at(df: pd.DataFrame, target: tuple[str, date]) -> pd.Series:
    symbol, day = target
    return (df["symbol"] == symbol) & (df["trading_date"] == day)


def _between(df: pd.DataFrame, start: date, end: date) -> pd.DataFrame:
    return df[df["trading_date"].between(start, end)].reset_index(drop=True)


def fetch_a(start: date, end: date) -> pd.DataFrame:
    """The raw feed: unadjusted prices with planted defects."""
    df = _clean_prices().copy()

    symbol, ex_date = EX_RIGHTS
    after = (df["symbol"] == symbol) & (df["trading_date"] >= ex_date)
    df.loc[after, ["open", "high", "low", "close"]] *= 0.8

    df.loc[_at(df, HIGH_BELOW_LOW), "high"] = (
        df.loc[_at(df, HIGH_BELOW_LOW), "low"] - 100
    )
    df.loc[_at(df, ZERO_CLOSE), "close"] = 0
    df.loc[_at(df, NEGATIVE_VOLUME), "volume"] = -1
    df.loc[_at(df, MISSING_CLOSE), "close"] = np.nan
    df = df[~_at(df, MISSING_SESSION)]
    df = pd.concat([df, df[_at(df, DUPLICATE)]])
    return _between(df, start, end)


def fetch_b(start: date, end: date) -> pd.DataFrame:
    """The second feed: back-adjusted prices, clean except for one bad close."""
    df = _clean_prices().copy()
    adjusted = df["symbol"] == EX_RIGHTS[0]
    df.loc[adjusted, ["open", "high", "low", "close"]] *= 0.8
    df.loc[_at(df, SOURCE_MISMATCH), ["high", "close"]] *= 1.03
    return _between(df, start, end)
