"""The data lake: one Parquet file per source and date range.

A batch file keeps every row the source returned, duplicates included, so any
later question about the data can be answered without calling the source again.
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


def read_batch(path: Path) -> pd.DataFrame:
    # partitioning=None: do not turn the "source=..." folder into a column
    return pd.read_parquet(path, partitioning=None)
