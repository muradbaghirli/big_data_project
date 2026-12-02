"""Tests for SQL loading and dialect macros."""

from pathlib import Path

import pytest

from dfbench.config import MARTS, MODELS, Settings
from dfbench.sql import expand_macros, load_sql, resolve_file, tpch_query_names


def test_days_between_per_dialect() -> None:
    """``days_between`` expands to datediff in Spark and to date subtraction in DataFusion."""
    sql = "select {{days_between(commit_date, receipt_date)}} as d"
    assert expand_macros(sql, "spark", 1) == "select datediff(receipt_date, commit_date) as d"
    assert expand_macros(sql, "datafusion", 1) == "select (receipt_date - commit_date) as d"


def test_q11_fraction_scales_with_sf() -> None:
    """Q11's threshold fraction is 0.0001 / SF."""
    assert expand_macros("{{Q11_FRACTION}}", "spark", 10) == "0.0000100000"


def test_unknown_macro_and_dialect() -> None:
    """Unknown macros and dialects fail loudly instead of producing bad SQL."""
    with pytest.raises(ValueError):
        expand_macros("{{NOPE}}", "spark", 1)
    with pytest.raises(ValueError):
        expand_macros("select 1", "duckdb", 1)


def test_override_file_wins(tmp_path: Path) -> None:
    """A ``<name>.<dialect>.sql`` file overrides the shared one for that dialect only."""
    (tmp_path / "x.sql").write_text("select 1;")
    (tmp_path / "x.spark.sql").write_text("select 2;")
    assert resolve_file(tmp_path, "x", "spark").name == "x.spark.sql"
    assert load_sql(tmp_path, "x", "datafusion", 1) == "select 1"


@pytest.mark.parametrize("dialect", ["datafusion", "spark"])
def test_all_sql_files_load(dialect: str) -> None:
    """Every TPC-H query, model and mart loads with no unexpanded macros left."""
    s = Settings()
    texts = [load_sql(s.sql_dir / "tpch", q, dialect, 10) for q in tpch_query_names()]
    texts += [load_sql(s.sql_dir / "models", m, dialect, 10) for m in MODELS]
    texts += [load_sql(s.sql_dir / "marts", m, dialect, 10) for m in MARTS]
    assert len(texts) == 22 + len(MODELS) + len(MARTS)
    for t in texts:
        assert "{{" not in t and not t.endswith(";")
