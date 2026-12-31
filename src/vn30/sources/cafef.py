"""Daily prices from the files CafeF offers for download, without an account.

https://cafef.vn/du-lieu/du-lieu-download.chn

CafeF publishes two files per session, one for the stocks and one for the indices,
and the same two with the whole history. The history is downloaded once by hand into
data/raw/cafef; sessions after it are fetched one by one. CafeF gives the data for
reference only, so it stays out of Git.
"""

import hashlib
import io
import time
import zipfile
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import requests

from vn30 import config
from vn30.lake import COLUMNS

BASE_URL = "https://cafefnew.mediacdn.vn/data/ami_data"
KINDS = ["SolieuGD.Raw", "Index"]  # stocks as traded, not adjusted, and the indices
HEADERS = {
    "ticker": "symbol",
    "dtyyyymmdd": "trading_date",
    "open": "open",
    "high": "high",
    "low": "low",
    "close": "close",
    "volume": "volume",
}
# In the Mendeley file, but out of the VN30 before its history here starts.
OLD_MEMBERS = ["KDH", "NVL", "PDR", "PNJ", "REE", "SBT", "TCH"]
# The file has older rows under these tickers that are not the stock we want.
STARTS_ON = {
    "LPB": date(2020, 11, 9),  # a few weeks of 2017, then nothing for three years
    "VPL": date(2025, 5, 13),  # the ticker of another company until 2011
}
# The history file lacks most stocks on these sessions; the daily files have them.
# 3 February 2025 has no daily file, and the one of 14 August 2025 has the same gap.
HOLES = [
    date(2023, 1, 5),
    date(2023, 1, 6),
    date(2023, 1, 9),
    date(2023, 1, 10),
    date(2023, 1, 11),
    date(2023, 1, 12),
]
PRICE_SCALE = 1000  # stocks are quoted in thousand VND, indices in points
MAX_SESSIONS = 40  # more than this is a job for the history file
MAX_ATTEMPTS = 4
FINAL_AFTER = timedelta(days=7)  # until then CafeF may still correct a file
SATURDAY = 5


def read_archive(content: bytes | Path, symbols: set[str]) -> pd.DataFrame:
    """Every row about our symbols in the CSV files of one archive."""
    source = io.BytesIO(content) if isinstance(content, bytes) else content
    frames = []
    with zipfile.ZipFile(source) as archive:
        for name in archive.namelist():
            if not name.lower().endswith(".csv"):
                continue
            with archive.open(name) as file:
                frame = pd.read_csv(file, dtype={0: "string"})
            frame.columns = [
                "".join(ch for ch in str(c).lower() if ch.isalpha())
                for c in frame.columns
            ]
            missing = [h for h in HEADERS if h not in frame.columns]
            if missing:
                raise ValueError(
                    f"{name} has no column {missing}, only {list(frame.columns)}."
                )
            frame = frame[list(HEADERS)].rename(columns=HEADERS)
            frame["symbol"] = frame["symbol"].str.strip().str.upper()
            frames.append(frame[frame["symbol"].isin(symbols)])
    if not frames:
        raise ValueError("The archive holds no CSV file.")
    return to_frame(pd.concat(frames, ignore_index=True))


def to_frame(df: pd.DataFrame) -> pd.DataFrame:
    out = df[COLUMNS].copy()
    day = pd.to_datetime(out["trading_date"].astype("string"), format="%Y%m%d")
    out["trading_date"] = day.dt.date
    prices = ["open", "high", "low", "close"]
    is_stock = out["symbol"] != config.INDEX_SYMBOL
    out[prices] = out[prices].astype(float)
    out.loc[is_stock, prices] *= PRICE_SCALE
    # 25.35 * 1000 is 25350.000000000004: cut the rounding noise.
    out[prices] = out[prices].round(4)
    too_early = day < pd.to_datetime(out["symbol"].map(STARTS_ON))
    return out[~too_early]


def history_files() -> dict[str, Path]:
    """The newest history file of each kind, if there is one."""
    found = {}
    for kind in KINDS:
        files = (config.RAW_DIR / "cafef").glob(f"CafeF.{kind}.Upto*.zip")
        newest = max(files, key=_history_end, default=None)
        if newest is not None:
            found[kind] = newest
    return found


def _history_end(path: Path) -> date:
    digits = path.stem.split("Upto")[-1]
    return date(int(digits[4:8]), int(digits[2:4]), int(digits[:2]))


def saved_copies(kind: str, day: date) -> list[Path]:
    """The downloads of one session file, the last one fetched at the end."""
    folder = config.LAKE_DIR / "original" / "cafef" / str(day)
    return sorted(folder.glob(f"CafeF.{kind}.*.zip"), key=lambda p: p.stat().st_mtime)


def final_copy(kind: str, day: date) -> Path | None:
    """The saved file, if it was fetched long enough after the session to be final."""
    copies = saved_copies(kind, day)
    if copies:
        fetched = date.fromtimestamp(copies[-1].stat().st_mtime)
        if fetched >= day + FINAL_AFTER:
            return copies[-1]
    return None


def save_copy(content: bytes, kind: str, day: date) -> None:
    """Keep a download as it came, before anything is read from it.

    The name holds a hash of the content, so a file that CafeF corrects later does
    not replace the first one. The modification time says when it was last fetched.
    """
    digest = hashlib.sha256(content).hexdigest()[:8]
    folder = config.LAKE_DIR / "original" / "cafef" / str(day)
    folder.mkdir(parents=True, exist_ok=True)
    partial = folder / f"{digest}.partial"
    partial.write_bytes(content)
    partial.replace(folder / f"CafeF.{kind}.{day:%d%m%Y}.{digest}.zip")


def download(session: requests.Session, kind: str, day: date) -> bytes | None:
    """The file of one session, or None when CafeF has none.

    Mostly the market was closed, but the file can also be late or missing. A late
    one is picked up by the next daily runs, because each reads at least a week.
    """
    saved = final_copy(kind, day)
    if saved is not None:
        return saved.read_bytes()
    url = f"{BASE_URL}/{day:%Y%m%d}/CafeF.{kind}.{day:%d%m%Y}.zip"
    for attempt in range(1, MAX_ATTEMPTS + 1):
        last_try = attempt == MAX_ATTEMPTS
        try:
            response = session.get(url, timeout=30)
        except (requests.ConnectionError, requests.Timeout):
            if last_try:
                raise
        else:
            if response.status_code == 404:
                return None
            retryable = response.status_code == 429 or response.status_code >= 500
            if last_try or not retryable:
                response.raise_for_status()
                if not zipfile.is_zipfile(io.BytesIO(response.content)):
                    # Such as an error page. Saved, it would pass for the final file.
                    raise ValueError(f"CafeF did not send a zip file for {url}.")
                save_copy(response.content, kind, day)
                return response.content
        time.sleep(2**attempt)
    raise AssertionError("unreachable")


def fill_holes(
    history: pd.DataFrame, start: date, end: date, session: requests.Session
) -> pd.DataFrame:
    """The history plus the rows that only the daily files have."""
    key = ["symbol", "trading_date"]
    known = pd.MultiIndex.from_frame(history[key])
    first_day = history.groupby("symbol")["trading_date"].min()
    frames = [history]
    for day in HOLES:
        if start <= day <= end:
            content = download(session, KINDS[0], day)
            if content is not None:
                extra = read_archive(content, set(history["symbol"]))
                # A stock may trade elsewhere before its history here starts. Those
                # rows would turn all the time in between into missing sessions.
                has_started = extra["symbol"].map(first_day) <= extra["trading_date"]
                is_known = pd.MultiIndex.from_frame(extra[key]).isin(known)
                frames.append(extra[has_started & ~is_known])
    return pd.concat(frames, ignore_index=True)


def fetch(
    start: date, end: date, session: requests.Session | None = None
) -> pd.DataFrame:
    symbols = {config.INDEX_SYMBOL, *config.read_symbols(), *OLD_MEMBERS}
    session = session or requests.Session()
    history = history_files()
    covered_to = min(map(_history_end, history.values())) if len(history) == 2 else None

    frames = [pd.DataFrame(columns=COLUMNS)]
    first_download = start
    if covered_to and start <= covered_to:
        rows = pd.concat([read_archive(path, symbols) for path in history.values()])
        frames.append(fill_holes(rows, start, min(end, covered_to), session))
        first_download = covered_to + timedelta(days=1)

    days = [
        first_download + timedelta(days=n)
        for n in range((end - first_download).days + 1)
    ]
    days = [day for day in days if day.weekday() < SATURDAY]
    missing = [day for day in days if not all(final_copy(k, day) for k in KINDS)]
    if len(missing) > MAX_SESSIONS:
        raise ValueError(
            f"{len(missing)} sessions are too many to download one by one. Put a newer "
            f"history file in {config.RAW_DIR / 'cafef'}."
        )
    for day in days:
        for kind in KINDS:
            content = download(session, kind, day)
            if content is not None:
                frames.append(read_archive(content, symbols))
    df = pd.concat([f for f in frames if len(f)] or frames, ignore_index=True)
    return df[df["trading_date"].between(start, end)].reset_index(drop=True)
