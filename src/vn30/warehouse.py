"""Build the warehouse with dbt: only what changed, or everything when needed."""

import hashlib
import subprocess
from datetime import datetime

import psycopg

from vn30 import config
from vn30.quality import PRICE_LIMIT, RULES


def fingerprint() -> str:
    """A hash of everything, apart from prices, that decides what the tables hold.

    When a model, a quality rule, the basket history or the choice of sources
    changes, rows built earlier are out of date and the build must start over.
    """
    digest = hashlib.sha256(
        repr((config.configured_sources(), RULES, PRICE_LIMIT)).encode()
    )
    for folder in ["models", "macros", "seeds"]:
        for path in sorted((config.DBT_DIR / folder).rglob("*")):
            if path.suffix in {".sql", ".csv"}:
                digest.update(path.name.encode())
                digest.update(path.read_text(encoding="utf-8").encode())
    return digest.hexdigest()


def build(conn: psycopg.Connection, full_refresh: bool = False) -> str:
    """Run dbt and return the mode used. The caller must hold the writer lock."""
    current = fingerprint()
    last = conn.execute(
        "SELECT fingerprint FROM ops.warehouse_build ORDER BY id DESC LIMIT 1"
    ).fetchone()
    mode = (
        "full" if full_refresh or last is None or last[0] != current else "incremental"
    )
    # Taken before dbt reads anything. The lock keeps other writers out, so
    # every later change gets a later timestamp and the next build sees it.
    data_as_of: datetime = conn.execute("SELECT clock_timestamp()").fetchone()[0]

    folder = str(config.DBT_DIR)
    command = ["dbt", "build", "--project-dir", folder, "--profiles-dir", folder]
    if mode == "full":
        command.append("--full-refresh")
    subprocess.run(command, check=True)

    # Saved only on success, so a failed build is redone from the same point.
    conn.execute(
        """INSERT INTO ops.warehouse_build (data_as_of, fingerprint, mode)
           VALUES (%s, %s, %s)""",
        (data_as_of, current, mode),
    )
    return mode
