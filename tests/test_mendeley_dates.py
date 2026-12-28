from datetime import date

import pandas as pd
import pytest

from vn30.sources import mendeley
from vn30.sources.mendeley_dates import restore_dates

SESSIONS = [d.date() for d in pd.bdate_range("2006-01-02", "2021-07-28")][::-1]


def as_shown(session: date, month_lost: bool) -> date:
    """What the file shows for a real session: the damage we want to undo."""
    shifted = session - pd.Timedelta(days=732)
    year, month, day = shifted.year + 2, shifted.month, shifted.day
    if month_lost:
        return date(year - 1, 12, day)
    if (month, day) == (2, 29):
        return date(year, 3, 1)
    return date(year, month, day)


@pytest.mark.parametrize("months_kept_from", ["2022-01-01", "2018-03-01", "2006-01-01"])
def test_every_session_is_restored(months_kept_from):
    kept_from = date.fromisoformat(months_kept_from)
    shown = [as_shown(d, month_lost=d < kept_from) for d in SESSIONS]
    assert restore_dates(shown) == SESSIONS


def test_a_date_that_fits_nowhere_is_left_empty():
    shown = [date(2021, 7, 27), date(2021, 7, 28), date(2021, 7, 26)]
    assert restore_dates(shown) == [date(2021, 7, 28), None, date(2021, 7, 27)]


def raw_file(index_change_of_vcb):
    days = SESSIONS[:300]
    frames = [
        pd.DataFrame(
            {
                "ticker": symbol,
                "Time": [as_shown(d, month_lost=True) for d in days],
                "close": range(300),
                "vnic": change,
            }
        )
        for symbol, change in [("FPT", range(300)), ("VCB", index_change_of_vcb)]
    ]
    return pd.concat(frames, ignore_index=True)


def test_published_file_gets_real_dates():
    df = mendeley.map_columns(raw_file(range(300)))
    assert df["trading_date"].tolist() == SESSIONS[:300] * 2


def test_index_close_comes_from_its_change():
    # 29 July 2021: the VN-Index rose 16.53 points and closed at 1,293.60.
    raw = pd.DataFrame(
        {
            "ticker": ["VCB"],
            "Time": [date(2020, 12, 28)],
            "close": [97.9],
            "vnic": [16.53],
            "vnipc": [1.277829],
        }
    )
    df = mendeley.map_columns(pd.concat([raw, raw.assign(ticker="BID")]))
    index = df[df["symbol"] == "VNINDEX"]
    assert index["trading_date"].tolist() == [date(2021, 7, 29)]
    assert index["close"].tolist() == [1293.6]


def test_stocks_that_disagree_on_the_market_stop_the_load():
    with pytest.raises(ValueError, match="look wrong"):
        mendeley.map_columns(raw_file(range(1, 301)))
