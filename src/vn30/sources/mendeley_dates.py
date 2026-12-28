"""Restore the dates of the Mendeley VN30 file.

The file's Time column is wrong in two ways. Both were worked out from the file
itself, so the result is an inference, not a published correction.

1. Most rows lost their month. Excel turns "month 0 of 2015" into December 2014,
   so the row shows December of the year before. Rows are stored newest first,
   which lets us count the months back.
2. Every date comes from a calendar that is shifted by 732 days and labelled two
   years later. Its leap years are 2006, 2010, 2014 and 2018, and its labels are
   one or two days before the real session.

The file also repeats the VN-Index change (vnic) on every stock's row. It is not
used to restore the dates, so it can show whether they are right.
"""

from collections.abc import Iterable
from datetime import date, timedelta

import pandas as pd

LAST_LABEL = (2021, 7, 31)  # the file ends in July 2021
SHIFT = timedelta(days=732)
SATURDAY = 5
MIN_AGREEMENT = 0.99

Label = tuple[int, int, int]  # year, month and day as the shifted calendar has them


def _session(label: Label) -> date | None:
    """The real date of a label, or None if the label is not a day at all."""
    year, month, day = label
    try:
        return date(year - 2, month, day) + SHIFT
    except ValueError:
        return None


def _restore_label(shown: date, newer: Label) -> Label | None:
    """The latest label that fits the date shown and is older than `newer`."""
    if shown.month == 12:
        for month in range(12, 0, -1):
            label = (shown.year + 1, month, shown.day)
            if label < newer and _session(label):
                return label
    label = (shown.year, shown.month, shown.day)
    leap_day = (shown.year, 2, 29)
    # Excel shows 29 February 2018 as 1 March, because 2018 has no such day.
    may_be_leap_day = label[1:] == (3, 1) and _session(leap_day)
    if may_be_leap_day and (label == newer or _session(label).weekday() >= SATURDAY):
        label = leap_day
    return label if label < newer and _session(label) else None


def restore_dates(shown: Iterable[object]) -> list[date | None]:
    """Restore one symbol's dates, given newest first. None means not restored."""
    newer = (*LAST_LABEL[:2], LAST_LABEL[2] + 1)
    restored = []
    for value in shown:
        label = None if pd.isna(value) else _restore_label(value, newer)
        session = _session(label) if label else None
        if session and session.weekday() >= SATURDAY:
            session = None
        restored.append(session)
        newer = label or newer
    return restored


def market_agreement(dates: pd.Series, index_change: pd.Series) -> float:
    """Share of rows whose index change is the usual one for their session."""
    rows = pd.DataFrame({"day": dates, "change": index_change}).dropna()
    by_day = rows.groupby("day")["change"]
    shared = by_day.transform("size") > 1
    usual = by_day.transform(lambda s: s.mode().iloc[0])
    return float((rows["change"] == usual)[shared].mean())


def repair(symbols: pd.Series, dates: pd.Series, index_change: pd.Series) -> pd.Series:
    """Restore every date, or fail if the stocks do not agree on the market."""
    restored = dates.groupby(symbols, sort=False).transform(restore_dates)
    agreement = market_agreement(restored, index_change)
    if not agreement >= MIN_AGREEMENT:
        raise ValueError(
            f"Restored dates look wrong: only {agreement:.1%} of the rows agree on "
            "the VN-Index change of their session."
        )
    return restored
