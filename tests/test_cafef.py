import io
import os
import zipfile
from datetime import date, datetime, time, timedelta

import pytest
import requests

from vn30 import config
from vn30.sources import cafef

HEADER = "<Ticker>,<DTYYYYMMDD>,<Open>,<High>,<Low>,<Close>,<Volume>"
FRIDAY, MONDAY = date(2026, 12, 25), date(2026, 12, 28)


def archive(*rows, header=HEADER):
    """Like the real files: a byte order mark, Windows line ends, one CSV per market."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as file:
        for market, lines in [("HSX", rows), ("HNX", ["SHS,20261225,9,9,9,9,1"])]:
            text = "\r\n".join([header, *lines, ""])
            file.writestr(f"CafeF.RAW_{market}.csv", text.encode("utf-8-sig"))
    return buffer.getvalue()


class FakeSession:
    """Answers from a dict of file name -> content, and 404 for the rest."""

    def __init__(self, files):
        self.files = files
        self.asked = []

    def get(self, url, timeout):
        name = url.rsplit("/", 1)[-1]
        self.asked.append(name)
        return FakeResponse(self.files.get(name))


class FakeResponse:
    def __init__(self, content):
        self.content = content
        self.status_code = 200 if content else 404

    def raise_for_status(self):
        assert self.status_code < 400


@pytest.fixture
def raw(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "RAW_DIR", tmp_path)
    monkeypatch.setattr(config, "LAKE_DIR", tmp_path / "lake")
    (tmp_path / "cafef").mkdir()
    return tmp_path / "cafef"


def test_sessions_are_downloaded_and_closed_days_skipped(raw):
    session = FakeSession(
        {
            "CafeF.SolieuGD.Raw.25122026.zip": archive(
                "FPT,20261225,95.1,96,94.5,95.35,1000", "XYZ,20261225,1,1,1,1,1"
            ),
            "CafeF.Index.25122026.zip": archive("VNINDEX,20261225,1,2,1,1700.5,9"),
        }
    )
    df = cafef.fetch(FRIDAY, MONDAY, session)
    # Stocks come out in VND, the index in points, and other stocks are left out.
    assert df[["symbol", "trading_date", "close"]].values.tolist() == [
        ["FPT", FRIDAY, 95350.0],
        ["VNINDEX", FRIDAY, 1700.5],
    ]
    assert len(session.asked) == 4  # nothing is asked for the weekend


def test_history_file_is_used_up_to_its_date(raw):
    old = "FPT,20260105,90,90,90,90,1"
    newest = "FPT,20261225,95,95,95,95,1"
    (raw / "CafeF.SolieuGD.Raw.Upto25122026.zip").write_bytes(archive(old, newest))
    (raw / "CafeF.Index.Upto25122026.zip").write_bytes(
        archive("VNINDEX,20260105,1,1,1,1700,1")
    )
    session = FakeSession(
        {"CafeF.SolieuGD.Raw.28122026.zip": archive("FPT,20261228,96,96,96,96,1")}
    )
    df = cafef.fetch(date(2026, 1, 1), MONDAY, session)
    fpt = df[df["symbol"] == "FPT"]
    assert fpt["trading_date"].tolist() == [date(2026, 1, 5), FRIDAY, MONDAY]
    assert len(session.asked) == 2  # only the session after the history


def test_holes_in_the_history_are_filled_from_the_daily_file(raw):
    day = date(2023, 1, 5)
    (raw / "CafeF.SolieuGD.Raw.Upto25122026.zip").write_bytes(
        archive(
            "FPT,20230105,100,100,100,100,1",
            "VCB,20230104,60,60,60,60,1",
            "MCH,20251225,150,150,150,150,1",
        )
    )
    (raw / "CafeF.Index.Upto25122026.zip").write_bytes(
        archive("VNINDEX,20230105,1,1,1,1600,1")
    )
    session = FakeSession(
        {
            "CafeF.SolieuGD.Raw.05012023.zip": archive(
                "FPT,20230105,100,100,100,100,1",
                "VCB,20230105,61,61,61,61,1",
                "MCH,20230105,70,70,70,70,1",
            )
        }
    )
    df = cafef.fetch(date(2023, 1, 1), date(2023, 1, 5), session)
    # Only the missing row is added, not the stock whose history starts later, and
    # only the session with the hole is asked for.
    assert sorted(df.loc[df["trading_date"] == day, "symbol"]) == [
        "FPT",
        "VCB",
        "VNINDEX",
    ]
    assert session.asked == ["CafeF.SolieuGD.Raw.05012023.zip"]


def test_long_period_without_history_is_refused(raw):
    with pytest.raises(ValueError, match="history file"):
        cafef.fetch(date(2020, 1, 1), MONDAY, FakeSession({}))


def test_changed_columns_are_reported(raw):
    content = archive("FPT,20261225,1", header="<Ticker>,<DTYYYYMMDD>,<Gia>")
    with pytest.raises(ValueError, match="close"):
        cafef.read_archive(content, {"FPT"})


def test_rows_of_a_reused_ticker_are_left_out():
    content = archive(
        "VPL,20250513,85,85,85,85,1",
        "VPL,20111223,9,9,9,9,1",
        "FPT,20111223,50,50,50,50,1",
    )
    df = cafef.read_archive(content, {"VPL", "FPT"})
    assert df[["symbol", "trading_date"]].values.tolist() == [
        ["VPL", date(2025, 5, 13)],
        ["FPT", date(2011, 12, 23)],
    ]


GOOD_FILE = archive("VNINDEX,20261225,1,2,1,1700.5,9")


class UnreliableSession:
    """Gives one prepared answer after the other: an error, or a status code."""

    def __init__(self, *answers):
        self.answers = list(answers)

    def get(self, url, timeout):
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        response = requests.Response()
        response.status_code = answer
        response._content = GOOD_FILE
        return response


@pytest.fixture
def waits(monkeypatch):
    seconds = []
    monkeypatch.setattr(cafef.time, "sleep", seconds.append)
    return seconds


def test_a_passing_problem_is_tried_again_with_longer_waits(raw, waits):
    session = UnreliableSession(requests.Timeout(), 503, 429, 200)
    assert cafef.download(session, "Index", FRIDAY) == GOOD_FILE
    assert waits == [2, 4, 8]


@pytest.mark.parametrize(
    ("answers", "error"),
    [
        ([requests.Timeout()] * 4, requests.Timeout),
        ([503] * 4, requests.HTTPError),
        ([403], requests.HTTPError),  # asking again would not help
    ],
)
def test_a_lasting_problem_stops_the_extract(raw, waits, answers, error):
    session = UnreliableSession(*answers)
    with pytest.raises(error):
        cafef.download(session, "Index", FRIDAY)
    assert session.answers == []
    assert not (config.LAKE_DIR / "original").exists()


def test_an_answer_that_is_not_a_zip_file_is_refused(raw):
    name = "CafeF.Index.25122026.zip"
    page = FakeSession({name: b"<html>Under maintenance</html>"})
    with pytest.raises(ValueError, match=f"did not send a zip file.*{name}"):
        cafef.download(page, "Index", FRIDAY)
    assert cafef.saved_copies("Index", FRIDAY) == []
    good = FakeSession({name: GOOD_FILE})
    assert cafef.download(good, "Index", FRIDAY) == GOOD_FILE


def test_downloads_are_kept_unchanged_with_every_correction(raw):
    name = "CafeF.Index.25122026.zip"
    first = archive("VNINDEX,20261225,1,2,1,1700.5,9")
    corrected = archive("VNINDEX,20261225,1,2,1,1701.5,9")
    for content in [first, first, corrected]:
        session = FakeSession({name: content})
        assert cafef.download(session, "Index", FRIDAY) == content
        assert session.asked == [name]  # a recent file is always asked for again
        fetched_on(FRIDAY + timedelta(days=1))
    kept = (config.LAKE_DIR / "original/cafef/2026-12-25").iterdir()
    assert {path.read_bytes() for path in kept} == {first, corrected}


def fetched_on(day):
    """Pretend that every saved file was fetched on this day."""
    noon = datetime.combine(day, time(12)).timestamp()
    for path in config.LAKE_DIR.glob("original/cafef/*/*.zip"):
        os.utime(path, (noon, noon))


def test_old_sessions_are_read_from_the_saved_copy(raw, monkeypatch):
    monkeypatch.setattr(cafef, "MAX_SESSIONS", 1)
    files = {
        "CafeF.SolieuGD.Raw.25122026.zip": archive("FPT,20261225,95,95,95,95,1"),
        "CafeF.Index.25122026.zip": archive("VNINDEX,20261225,1,2,1,1700.5,9"),
    }
    first = cafef.fetch(FRIDAY, FRIDAY, FakeSession(files))
    fetched_on(FRIDAY + timedelta(days=7))
    offline = FakeSession({})
    assert cafef.fetch(FRIDAY, FRIDAY, offline).equals(first)
    assert offline.asked == []
    # The saved session does not count towards the limit of one download.
    cafef.fetch(FRIDAY, MONDAY, offline)
    assert len(offline.asked) == 2
