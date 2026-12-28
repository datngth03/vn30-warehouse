"""Database tests run in a scratch database that is dropped afterwards.

They need a running Postgres (docker compose up -d) and are skipped without one.
"""

import shutil
from pathlib import Path

import psycopg
import pytest
from psycopg.conninfo import make_conninfo

from vn30 import config, warehouse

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
            for path in sorted(SQL_DIR.glob("00[1-9]*.sql")):
                conn.execute(path.read_text(encoding="utf-8"))
        yield dsn
        admin.execute(f"DROP DATABASE {SCRATCH} WITH (FORCE)")


@pytest.fixture
def conn(scratch_dsn):
    with psycopg.connect(scratch_dsn, autocommit=True) as connection:
        connection.execute(
            """TRUNCATE staging.daily_price, quality.issue, quality.load_audit,
                        ops.step_run, ops.check_result, ops.warehouse_build"""
        )
        yield connection


@pytest.fixture
def build(conn, monkeypatch):
    """Builds the warehouse in the scratch database: build(full_refresh=False)."""
    if shutil.which("dbt") is None:
        pytest.skip("dbt is not installed")
    monkeypatch.setattr(config, "DBT_DIR", Path(__file__).parents[1] / "dbt")
    monkeypatch.setenv("POSTGRES_DB", conn.info.dbname)
    monkeypatch.setenv("VN30_PRIMARY_SOURCE", "demo_a")
    monkeypatch.setenv("VN30_SECONDARY_SOURCE", "demo_b")
    conn.execute("DROP SCHEMA IF EXISTS warehouse CASCADE")
    return lambda **options: warehouse.build(conn, **options)
