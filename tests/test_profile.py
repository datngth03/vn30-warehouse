import pandas as pd
import pytest

from vn30.profile import profile_columns, read_table


def test_profile_reports_missing_and_distinct():
    df = pd.DataFrame(
        {"symbol": ["FPT", "FPT", "VCB", "VCB"], "close": [1.0, None, 2.0, 2.0]}
    )
    result = profile_columns(df)
    assert result.loc["close", "missing_pct"] == 25.0
    assert result.loc["symbol", "distinct"] == 2


def test_profile_handles_empty_column():
    result = profile_columns(pd.DataFrame({"note": [None, None]}))
    assert result.loc["note", "missing_pct"] == 100.0


def test_read_table_reads_csv(tmp_path):
    path = tmp_path / "prices.csv"
    path.write_text("symbol,close\nFPT,100\n")
    assert read_table(path).shape == (1, 2)


def test_read_table_rejects_unknown_type(tmp_path):
    with pytest.raises(ValueError, match="Unsupported"):
        read_table(tmp_path / "prices.pdf")
