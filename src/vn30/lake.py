"""The data lake: one Parquet file per source and date range.

A batch file keeps every row the source module returned, duplicates included, so
a load can be repeated or examined without reading the source again. It is not a
copy of the original: our symbols are already picked, prices are in VND and the
Mendeley dates are restored. Files downloaded by hand stay as they are in data/raw.
CafeF's daily files are kept unchanged in the lake too, under original/cafef.
"""

from datetime import date
from pathlib import Path

import pandas as pd

from vn30 import config

COLUMNS = ["symbol", "trading_date", "open", "high", "low", "close", "volume"]


def batch_path(source: str, start: date, end: date) -> Path:
    return config.LAKE_DIR / f"source={source}" / f"{start}_{end}.parquet"


def write_batch(df: pd.DataFrame, source: str, start: date, end: date) -> Path:
    """Write a batch. The same source and dates always replace the same file."""
    path = batch_path(source, start, end)
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_suffix(".partial")
    df[COLUMNS].to_parquet(partial, index=False)
    partial.replace(path)  # readers never see a half-written file
    return path


def newest_batch(source: str, end: date) -> Path:
    """The batch written last among those that end on this date."""
    batches = (config.LAKE_DIR / f"source={source}").glob(f"*_{end}.parquet")
    newest = max(batches, key=lambda path: path.stat().st_mtime, default=None)
    if newest is None:
        raise FileNotFoundError(f"No {source} batch ends on {end}. Run extract first.")
    return newest


def read_batch(path: Path) -> pd.DataFrame:
    # partitioning=None: do not turn the "source=..." folder into a column
    return pd.read_parquet(path, partitioning=None)
