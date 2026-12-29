"""Data sources. Each one is a function fetch(start, end) -> DataFrame.

The result has the columns in vn30.lake.COLUMNS, with prices in VND.
"""

from collections.abc import Callable
from datetime import date

import pandas as pd

from vn30.sources import cafef, demo, mendeley, ssi

Fetch = Callable[[date, date], pd.DataFrame]

SOURCES: dict[str, Fetch] = {
    "cafef": cafef.fetch,
    "ssi": ssi.fetch,
    "mendeley": mendeley.fetch,
    "demo_a": demo.fetch_a,
    "demo_b": demo.fetch_b,
}
