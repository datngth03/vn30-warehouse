from datetime import date

import pandas as pd
import pytest

from vn30.lake import COLUMNS
from vn30.sources import demo, mendeley, ssi


class FakeResponse:
    def __init__(self, status, body=None):
        self.status_code = status
        self._body = body

    def json(self):
        return self._body

    def raise_for_status(self):
        if self.status_code >= 400:
            raise ssi.requests.HTTPError(str(self.status_code))


class FakeSession:
    """Plays back a list of responses and records the pages requested."""

    def __init__(self, responses):
        self.headers = {}
        self.responses = list(responses)
        self.pages = []
        self.logins = 0

    def post(self, url, **kwargs):
        self.logins += 1
        return FakeResponse(200, {"accessToken": "token"})

    def get(self, url, params, **kwargs):
        self.pages.append(params["pageIndex"])
        return self.responses.pop(0)


def candle(day):
    return {
        "symbol": "FPT", "tradingDate": day, "open": "45.0", "high": "46.0",
        "low": "44.0", "close": "45.5", "volume": "1000", "value": "45500",
    }  # fmt: skip


@pytest.fixture(autouse=True)
def no_waiting(monkeypatch):
    monkeypatch.setattr(ssi.time, "sleep", lambda seconds: None)


def fetch(session):
    client = ssi.SsiClient("key", "secret", session)
    return client.daily_prices("FPT", date(2026, 1, 1), date(2026, 1, 31))


def test_ssi_reads_every_page():
    session = FakeSession(
        [
            FakeResponse(200, {"pageCount": 2, "data": [candle("2026-01-05")]}),
            FakeResponse(200, {"pageCount": 2, "data": [candle("2026-01-06")]}),
        ]
    )
    assert len(fetch(session)) == 2
    assert session.pages == [1, 2]


def test_ssi_retries_rate_limit_and_renews_expired_token():
    ok = FakeResponse(200, {"pageCount": 1, "data": [candle("2026-01-05")]})
    session = FakeSession([FakeResponse(429), FakeResponse(401), ok])
    assert len(fetch(session)) == 1
    assert session.logins == 2


def test_ssi_does_not_retry_a_bad_request():
    session = FakeSession([FakeResponse(400)])
    with pytest.raises(ssi.requests.HTTPError):
        fetch(session)
    assert len(session.pages) == 1


def test_ssi_scales_stocks_but_not_the_index():
    rows = [candle("2026-01-05"), candle("2026-01-05") | {"symbol": "VNINDEX"}]
    df = ssi.to_frame(rows, 1000)
    assert df["close"].tolist() == [45500, 45.5]
    assert df["trading_date"].iloc[0] == date(2026, 1, 5)


def test_ssi_accepts_an_empty_answer():
    assert list(ssi.to_frame([], 1000).columns) == COLUMNS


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
