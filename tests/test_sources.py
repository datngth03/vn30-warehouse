from datetime import date

import pandas as pd
import pytest

from vn30.sources import demo, mendeley


def test_mendeley_maps_headers_and_extracts_the_index(monkeypatch):
    monkeypatch.setenv("MENDELEY_PRICE_SCALE", "1")
    raw = pd.DataFrame(
        {
            "Ticker": ["fpt", "vcb"],
            "Date": ["2020-01-02", "2020-01-02"],
            "Close Price": [50, 90],
            "VN-Index": [966.67, 966.67],
        }
    )
    df = mendeley.map_columns(raw)
    assert df["symbol"].tolist() == ["FPT", "VCB", "VNINDEX"]
    assert df["close"].tolist() == [50, 90, 966.67]


def test_mendeley_names_the_headers_it_found_when_it_cannot_map():
    with pytest.raises(ValueError, match="Gia"):
        mendeley.map_columns(pd.DataFrame({"Gia": [1]}))


def test_mendeley_refuses_a_file_with_several_prices_per_session():
    raw = pd.DataFrame(
        {"ticker": ["FPT"] * 2, "date": ["2020-12-01"] * 2, "close": [50, 60]}
    )
    with pytest.raises(ValueError, match="several different closes"):
        mendeley.map_columns(raw)


def test_demo_window_does_not_change_the_prices():
    day = date(2025, 5, 5)
    long = demo.fetch_b(date(2025, 1, 1), date(2025, 12, 31))
    short = demo.fetch_b(day, day).reset_index(drop=True)
    same = long[long["trading_date"] == day].reset_index(drop=True)
    pd.testing.assert_frame_equal(short, same)
