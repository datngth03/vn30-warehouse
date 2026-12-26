from concurrent.futures import ThreadPoolExecutor
from datetime import date

import pytest

from vn30 import cli
from vn30.lake import write_batch
from vn30.sources import demo

START, END = date(2025, 2, 27), date(2025, 3, 5)


def test_overlapping_runs_wait_for_each_other(conn, scratch_dsn, monkeypatch, tmp_path):
    monkeypatch.setattr(cli.config, "database_dsn", lambda: scratch_dsn)
    monkeypatch.setattr(cli.config, "LAKE_DIR", tmp_path)
    write_batch(demo.fetch_a(START, END), "demo_a", START, END)

    def one_run(_):
        cli.load("demo_a", START, END)
        cli.quality()

    with ThreadPoolExecutor(4) as pool:
        list(pool.map(one_run, range(8)))
    assert conn.execute("SELECT count(*) FROM quality.load_audit").fetchone()[0] == 8
    duplicates = "SELECT count(*) FROM quality.issue WHERE rule = 'duplicate_key'"
    assert conn.execute(duplicates).fetchone()[0] == 1


def test_dates_in_the_wrong_order_are_refused(capsys):
    with pytest.raises(SystemExit):
        cli.parse_args(["run", "--from", "2025-02-01", "--to", "2025-01-01"])
    assert "--from must not be after --to" in capsys.readouterr().err
