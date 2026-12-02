"""Loading SQL files with per-engine dialect handling.

The SQL is written once and shared by every engine. Where dialects differ we use either:

* a macro in the shared file, e.g. ``{{days_between(start, end)}}``, expanded per engine, or
* a full override file ``<name>.<dialect>.sql`` next to ``<name>.sql`` (used only if needed).
"""

from __future__ import annotations

import re
from pathlib import Path

DIALECTS = ("datafusion", "spark")

_DAYS_BETWEEN = re.compile(r"\{\{\s*days_between\(\s*([^,]+?)\s*,\s*([^)]+?)\s*\)\s*\}\}")
_SIMPLE = re.compile(r"\{\{\s*([A-Z0-9_]+)\s*\}\}")


def expand_macros(sql: str, dialect: str, scale_factor: int) -> str:
    """Expand dialect macros and scale-factor dependent constants.

    Args:
        sql: Raw SQL text.
        dialect: ``"datafusion"`` or ``"spark"``.
        scale_factor: TPC-H scale factor (Q11's threshold depends on it).

    Returns:
        SQL ready to run on the given engine.

    Raises:
        ValueError: If the dialect or a macro name is unknown.
    """
    if dialect not in DIALECTS:
        raise ValueError(f"unknown dialect {dialect!r}")

    def days_between(m: re.Match[str]) -> str:
        start, end = m.group(1), m.group(2)
        if dialect == "spark":
            return f"datediff({end}, {start})"
        return f"({end} - {start})"  # DataFusion: date32 - date32 -> Int64 days

    constants = {"Q11_FRACTION": f"{0.0001 / scale_factor:.10f}"}

    def simple(m: re.Match[str]) -> str:
        name = m.group(1)
        if name not in constants:
            raise ValueError(f"unknown macro {{{{{name}}}}}")
        return constants[name]

    sql = _DAYS_BETWEEN.sub(days_between, sql)
    return _SIMPLE.sub(simple, sql)


def resolve_file(directory: Path, name: str, dialect: str) -> Path:
    """Pick the dialect-specific override if present, else the shared file.

    Args:
        directory: Directory containing the SQL files.
        name: File stem, e.g. ``"q01"`` or ``"fact_lineitem"``.
        dialect: Engine dialect.

    Returns:
        Path of the SQL file to use.

    Raises:
        FileNotFoundError: If neither file exists.
    """
    override = directory / f"{name}.{dialect}.sql"
    if override.exists():
        return override
    shared = directory / f"{name}.sql"
    if shared.exists():
        return shared
    raise FileNotFoundError(shared)


def load_sql(directory: Path, name: str, dialect: str, scale_factor: int) -> str:
    """Read a SQL file for an engine, with macros expanded and trailing semicolon removed.

    Args:
        directory: Directory containing the SQL files.
        name: File stem.
        dialect: Engine dialect.
        scale_factor: TPC-H scale factor.

    Returns:
        A single SQL statement.
    """
    text = resolve_file(directory, name, dialect).read_text()
    text = expand_macros(text, dialect, scale_factor).strip()
    return text.rstrip(";").strip()


def tpch_query_names() -> list[str]:
    """Names of the 22 TPC-H query files.

    Returns:
        ``["q01", ..., "q22"]``.
    """
    return [f"q{i:02d}" for i in range(1, 23)]
