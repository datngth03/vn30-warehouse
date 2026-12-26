"""Daily prices from the SSI market data API (v3).

https://developers.ssi.com.vn/docs/getting-started/first-api-call
"""

import os
import time
from datetime import date

import pandas as pd
import requests

from vn30.config import INDEX_SYMBOL, read_symbols
from vn30.lake import COLUMNS

BASE_URL = "https://api.ssi.com.vn"
PAGE_SIZE = 1000
MAX_ATTEMPTS = 5
PRICES = ["open", "high", "low", "close"]


class SsiClient:
    def __init__(self, key: str, secret: str, session: requests.Session | None = None):
        self._credentials = {"apiKey": key, "apiSecret": secret}
        self._session = session or requests.Session()
        self._pause = float(os.getenv("SSI_PAUSE_SECONDS", "0.5"))

    def _authenticate(self) -> None:
        response = self._session.post(
            f"{BASE_URL}/api/v3/auth/token", json=self._credentials, timeout=30
        )
        response.raise_for_status()
        token = response.json()["accessToken"]
        self._session.headers["Authorization"] = f"Bearer {token}"

    def _get(self, path: str, params: dict) -> dict:
        """GET with retries for rate limits, server errors and lost connections."""
        if "Authorization" not in self._session.headers:
            self._authenticate()
        for attempt in range(1, MAX_ATTEMPTS + 1):
            time.sleep(self._pause)
            last_try = attempt == MAX_ATTEMPTS
            try:
                response = self._session.get(BASE_URL + path, params=params, timeout=30)
            except (requests.ConnectionError, requests.Timeout):
                if last_try:
                    raise
            else:
                if response.status_code == 401 and not last_try:
                    self._authenticate()  # the token expired
                    continue
                retryable = response.status_code == 429 or response.status_code >= 500
                if last_try or not retryable:
                    response.raise_for_status()
                    return response.json()
            time.sleep(2**attempt)
        raise AssertionError("unreachable")

    def daily_prices(self, symbol: str, start: date, end: date) -> list[dict]:
        rows, page = [], 1
        while True:
            body = self._get(
                "/api/v3/data/ohlc",
                {
                    "symbol": symbol,
                    "from": start.isoformat(),
                    "to": end.isoformat(),
                    "timeFrame": "1d",
                    "pageIndex": page,
                    "pageSize": PAGE_SIZE,
                },
            )
            rows.extend(body["data"] or [])
            if page >= int(body.get("pageCount") or 1):
                return rows
            page += 1


def to_frame(rows: list[dict], price_scale: float) -> pd.DataFrame:
    df = pd.DataFrame(rows).rename(columns={"tradingDate": "trading_date"})
    df = df.reindex(columns=COLUMNS)
    df["trading_date"] = pd.to_datetime(df["trading_date"]).dt.date
    # The API sends numbers as text.
    for column in [*PRICES, "volume"]:
        df[column] = pd.to_numeric(df[column])
    # The index is in points, not VND, so it is never scaled.
    is_stock = df["symbol"] != INDEX_SYMBOL
    df[PRICES] = df[PRICES].astype(float)
    df.loc[is_stock, PRICES] *= price_scale
    return df


def fetch(start: date, end: date) -> pd.DataFrame:
    key, secret = os.getenv("SSI_API_KEY"), os.getenv("SSI_API_SECRET")
    if not key or not secret:
        raise RuntimeError("Set SSI_API_KEY and SSI_API_SECRET in .env first.")
    client = SsiClient(key, secret)
    rows = []
    for symbol in [INDEX_SYMBOL, *read_symbols()]:
        rows.extend(client.daily_prices(symbol, start, end))
    return to_frame(rows, float(os.getenv("SSI_PRICE_SCALE", "1000")))
