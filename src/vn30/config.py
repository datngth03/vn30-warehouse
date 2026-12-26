"""Settings, read from environment variables or a local .env file."""

import os
from pathlib import Path

from dotenv import load_dotenv
from psycopg.conninfo import make_conninfo

load_dotenv(Path.cwd() / ".env")

INDEX_SYMBOL = "VNINDEX"

DATA_DIR = Path(os.getenv("VN30_DATA_DIR", "data"))
LAKE_DIR = DATA_DIR / "lake"
RAW_DIR = DATA_DIR / "raw"
SYMBOLS_FILE = Path(os.getenv("VN30_SYMBOLS_FILE", "config/symbols.txt"))
DBT_DIR = Path(os.getenv("VN30_DBT_DIR", "dbt"))


def database_dsn() -> str:
    return make_conninfo(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )


def configured_sources() -> list[str]:
    """Primary source first. The secondary source is optional."""
    names = [os.environ["VN30_PRIMARY_SOURCE"], os.getenv("VN30_SECONDARY_SOURCE", "")]
    return [name for name in names if name]


def read_symbols() -> list[str]:
    lines = SYMBOLS_FILE.read_text(encoding="utf-8").splitlines()
    return [s.strip() for s in lines if s.strip() and not s.startswith("#")]
