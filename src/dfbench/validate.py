"""Cross-engine correctness check of saved TPC-H answers."""

from __future__ import annotations

import logging
from pathlib import Path

import numpy as np
import pandas as pd

from dfbench.config import Settings
from dfbench.sql import tpch_query_names

log = logging.getLogger(__name__)


def normalize(df: pd.DataFrame, decimals: int = 2) -> pd.DataFrame:
    """Canonicalize a result so different engines' outputs are comparable.

    Column names are dropped (engines name expressions differently), numeric and decimal
    columns become rounded floats, dates/strings become strings, and rows are sorted.

    Args:
        df: Query result.
        decimals: Rounding precision for numeric comparison.

    Returns:
        Normalized frame with positional integer column names.
    """
    out = pd.DataFrame()
    for i, col in enumerate(df.columns):
        s = df[col]
        numeric = pd.to_numeric(s, errors="coerce")
        if s.notna().sum() > 0 and numeric.notna().sum() == s.notna().sum():
            out[i] = numeric.astype(float).round(decimals)
        else:
            out[i] = s.astype(str).str.strip()
    return out.sort_values(list(out.columns)).reset_index(drop=True)


def compare(a: pd.DataFrame, b: pd.DataFrame, rel_tol: float = 1e-6) -> str | None:
    """Compare two normalized results.

    Args:
        a: Reference result.
        b: Candidate result.
        rel_tol: Relative tolerance for numeric columns.

    Returns:
        ``None`` if equal, else a short description of the first difference.
    """
    if a.shape != b.shape:
        return f"shape {a.shape} != {b.shape}"
    for c in a.columns:
        x, y = a[c], b[c]
        if x.dtype.kind == "f" and y.dtype.kind == "f":
            if not np.allclose(x.to_numpy(), y.to_numpy(), rtol=rel_tol, atol=0.01, equal_nan=True):
                return f"column {c} differs numerically"
        elif not (x.astype(str) == y.astype(str)).all():
            return f"column {c} differs"
    return None


def validate(settings: Settings, reference: str = "spark") -> list[tuple[str, str, str]]:
    """Compare every engine's saved answers against a reference engine.

    Args:
        settings: Benchmark settings.
        reference: Engine whose answers are treated as ground truth.

    Returns:
        List of ``(engine, query, verdict)``.
    """
    root = settings.results_dir / "answers" / f"sf{settings.scale_factor}"
    engines = sorted(p.name for p in root.iterdir() if p.is_dir()) if root.exists() else []
    if reference not in engines:
        if not engines:
            raise FileNotFoundError(f"no answers under {root}; run `dfbench tpch` first")
        reference = engines[0]
    report = []
    for q in tpch_query_names():
        ref_path: Path = root / reference / f"{q}.parquet"
        if not ref_path.exists():
            continue
        ref = normalize(pd.read_parquet(ref_path))
        for eng in engines:
            if eng == reference:
                continue
            path = root / eng / f"{q}.parquet"
            if not path.exists():
                report.append((eng, q, "missing"))
                continue
            diff = compare(ref, normalize(pd.read_parquet(path)))
            report.append((eng, q, "ok" if diff is None else f"MISMATCH: {diff}"))
    return report
