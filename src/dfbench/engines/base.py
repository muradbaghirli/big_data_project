"""Common engine interface."""

from __future__ import annotations

from abc import ABC, abstractmethod

import pyarrow as pa


class Engine(ABC):
    """A query engine that reads and writes tables in the shared Iceberg catalog.

    Attributes:
        name: Short engine name used in result files.
        dialect: SQL dialect key used to pick macros / override files.
    """

    name: str
    dialect: str

    @abstractmethod
    def query(self, sql: str, label: str) -> pa.Table:
        """Run a read-only query and return the full result.

        Args:
            sql: SQL text.
            label: Identifier used for engine-side metrics (e.g. Spark job group).

        Returns:
            The query result as an Arrow table.
        """

    @abstractmethod
    def create_table_as(self, identifier: str, sql: str, label: str) -> int:
        """Drop ``identifier`` if present, then create it from the result of ``sql``.

        Args:
            identifier: Target table, ``namespace.table``.
            sql: SELECT statement producing the table contents.
            label: Identifier used for engine-side metrics.

        Returns:
            Number of rows written.
        """

    def shuffle_bytes(self, label: str) -> int | None:
        """Bytes written to shuffle files by the work tagged ``label``.

        Args:
            label: Label passed to :meth:`query` or :meth:`create_table_as`.

        Returns:
            Shuffle write bytes, or ``None`` if the engine has no shuffle files.
        """
        return None

    def explain(self, sql: str) -> str:
        """Physical plan of ``sql`` as text (for the report and for Comet fallback checks).

        Args:
            sql: SQL text.

        Returns:
            Plan text.
        """
        return ""

    def close(self) -> None:  # noqa: B027 - optional hook, default is a no-op
        """Release engine resources."""
