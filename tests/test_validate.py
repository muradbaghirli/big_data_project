"""Tests for cross-engine result normalization and comparison."""

from decimal import Decimal

import pandas as pd

from dfbench.validate import compare, normalize


def test_decimal_vs_float_and_column_names_and_order() -> None:
    """Results equal up to type, column naming and row order compare as equal."""
    a = pd.DataFrame({"flag": ["B", "A"], "sum(x)": [Decimal("1.50"), Decimal("2.25")]})
    b = pd.DataFrame({"f": ["A", "B"], "s": [2.25, 1.5000000001]})
    assert compare(normalize(a), normalize(b)) is None


def test_detects_differences() -> None:
    """Different values or shapes are reported."""
    a = normalize(pd.DataFrame({"x": [1.0, 2.0]}))
    assert compare(a, normalize(pd.DataFrame({"x": [1.0, 3.0]}))) is not None
    assert compare(a, normalize(pd.DataFrame({"x": [1.0]}))) is not None
