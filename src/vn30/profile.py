"""Describe a raw price file before designing how to load it."""

from pathlib import Path

import pandas as pd


def read_table(path: Path) -> pd.DataFrame:
    suffix = path.suffix.lower()
    if suffix == ".csv":
        return pd.read_csv(path)
    if suffix == ".xlsx":
        return pd.read_excel(path)
    raise ValueError(f"Unsupported file type: {suffix or path.name}")


def profile_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Return one row per column: type, missing share, distinct count, example."""
    return pd.DataFrame(
        {
            "dtype": df.dtypes.astype(str),
            "missing_pct": (df.isna().mean() * 100).round(2),
            "distinct": df.nunique(),
            "example": [
                df[c].dropna().iloc[0] if df[c].notna().any() else None for c in df
            ],
        }
    )


def print_profile(path: Path) -> None:
    df = read_table(path)
    print(f"{path.name}: {len(df):,} rows, {df.shape[1]} columns")
    print(f"Fully duplicated rows: {df.duplicated().sum():,}\n")
    print(profile_columns(df).to_string())
