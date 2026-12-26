"""Database tests run in a scratch database that is dropped afterwards.

They need a running Postgres (docker compose up -d) and are skipped without one.
"""

from pathlib import Path

import psycopg
import pytest
from psycopg.conninfo import make_conninfo

from vn30 import config

SQL_DIR = Path(__file__).parents[1] / "sql"
SCRATCH = "vn30_test"


@pytest.fixture(scope="session")
def scratch_dsn():
    try:
        admin = psycopg.connect(
            config.database_dsn(), autocommit=True, connect_timeout=3
        )
    except (KeyError, psycopg.OperationalError) as error:
        pytest.skip(f"no database: {error!r}")
    with admin:
        admin.execute(f"DROP DATABASE IF EXISTS {SCRATCH} WITH (FORCE)")
        admin.execute(f"CREATE DATABASE {SCRATCH}")
        dsn = make_conninfo(config.database_dsn(), dbname=SCRATCH)
        with psycopg.connect(dsn) as conn:
            for name in ["001_staging.sql", "002_quality.sql"]:
                conn.execute((SQL_DIR / name).read_text(encoding="utf-8"))
        yield dsn
        admin.execute(f"DROP DATABASE {SCRATCH} WITH (FORCE)")


@pytest.fixture
def conn(scratch_dsn):
    with psycopg.connect(scratch_dsn, autocommit=True) as connection:
        connection.execute(
            "TRUNCATE staging.daily_price, quality.issue, quality.load_audit"
        )
        yield connection
