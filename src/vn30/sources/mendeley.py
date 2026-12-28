"""The Mendeley VN30 dataset (CC BY 4.0), downloaded by hand into data/raw.

https://data.mendeley.com/datasets/gwpms6k9y5
"""

import os
from datetime import date

import pandas as pd

from vn30 import config
from vn30.lake import COLUMNS
from vn30.profile import read_table
from vn30.sources.mendeley_dates import repair

# Accepted headers, compared in lower case without spaces, dots or underscores.
ALIASES = {
    "symbol": ["symbol", "ticker", "stock", "code", "company"],
    "trading_date": ["tradingdate", "date", "time", "day"],
    "open": ["open", "openprice"],
    "high": ["high", "highprice"],
    "low": ["low", "lowprice"],
    "close": ["close", "closeprice", "price", "closingprice"],
    "volume": ["volume", "vol", "tradingvolume"],
}
REQUIRED = ["symbol", "trading_date", "close"]
INDEX_ALIASES = ["vnindex", "vni"]
# Only the published file has these two. The second is a percentage of the
# session's own close, not of the one before, so the close can be worked out.
INDEX_CHANGE = "vnic"
INDEX_CHANGE_PCT = "vnipc"
MAX_CONFLICTS = 0.01


def _key(name: object) -> str:
    return "".join(ch for ch in str(name).lower() if ch.isalnum())


def map_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Rename source headers to ours. Fail with the headers found, never guess."""
    by_key = {_key(c): c for c in df.columns}
    found = {}
    for ours, aliases in ALIASES.items():
        match = next((by_key[a] for a in aliases if a in by_key), None)
        if match is not None:
            found[ours] = match
    missing = [c for c in REQUIRED if c not in found]
    if missing:
        raise ValueError(
            f"No column found for {missing}. The file has {list(df.columns)}. "
            "Add the right header to ALIASES in vn30/sources/mendeley.py."
        )
    out = pd.DataFrame({c: df[found[c]] if c in found else None for c in COLUMNS})
    out["symbol"] = out["symbol"].astype("string").str.strip().str.upper()
    out["trading_date"] = pd.to_datetime(out["trading_date"]).dt.date
    if INDEX_CHANGE in by_key:
        out["trading_date"] = repair(
            out["symbol"], out["trading_date"], df[by_key[INDEX_CHANGE]]
        )
    prices = ["open", "high", "low", "close"]
    for column in [*prices, "volume"]:
        out[column] = pd.to_numeric(out[column])
    scale = float(os.getenv("MENDELEY_PRICE_SCALE", "1"))
    out[prices] = out[prices].astype(float) * scale
    _refuse_conflicts(out)

    # In a panel file the index is usually a column repeated for every stock.
    index_close = _index_close(df, by_key)
    if index_close is not None and config.INDEX_SYMBOL not in set(out["symbol"]):
        index = pd.DataFrame(
            {"trading_date": out["trading_date"], "close": index_close}
        ).dropna()
        index = index.drop_duplicates("trading_date").assign(symbol=config.INDEX_SYMBOL)
        out = pd.concat([out, index.reindex(columns=COLUMNS)], ignore_index=True)
    return out


def _index_close(df: pd.DataFrame, by_key: dict[str, str]) -> pd.Series | None:
    column = next((by_key[a] for a in INDEX_ALIASES if a in by_key), None)
    if column is not None:
        return pd.to_numeric(df[column])
    if INDEX_CHANGE in by_key and INDEX_CHANGE_PCT in by_key:
        change = pd.to_numeric(df[by_key[INDEX_CHANGE]])
        percent = pd.to_numeric(df[by_key[INDEX_CHANGE_PCT]])
        # A session without any change says nothing about the level: leave it out.
        return (change / percent.where(percent != 0) * 100).round(2)
    return None


def _refuse_conflicts(df: pd.DataFrame) -> None:
    """Stop when one session often has several prices: the dates must be wrong.

    The loader keeps one row per symbol and session, so it would drop the rest.
    """
    dated = df.dropna(subset=["symbol", "trading_date"])
    prices = dated.groupby(["symbol", "trading_date"])["close"].nunique()
    share = (prices > 1).mean()
    if share > MAX_CONFLICTS:
        raise ValueError(
            f"{share:.0%} of the sessions have several different closes for the same "
            "symbol. Check the date column before loading this file."
        )


def fetch(start: date, end: date) -> pd.DataFrame:
    folder = config.RAW_DIR / "mendeley"
    files = sorted(p for p in folder.glob("*") if p.suffix.lower() in {".csv", ".xlsx"})
    if len(files) != 1:
        raise FileNotFoundError(
            f"Expected exactly one .csv or .xlsx file in {folder}, found {len(files)}."
        )
    df = map_columns(read_table(files[0]))
    # Rows without a date are kept: the loader counts and rejects them.
    keep = df["trading_date"].isna() | df["trading_date"].between(start, end)
    return df[keep].reset_index(drop=True)
